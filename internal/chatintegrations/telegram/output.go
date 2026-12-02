package telegram

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/agents"
	"github.com/koltsovdev/pandbox/internal/chatintegrations"
	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
	"github.com/koltsovdev/pandbox/internal/terminal"
)

var (
	errAccessDenied      = errors.New("access to the Telegram chat was denied")
	errAccessUnknown     = errors.New("could not confirm access to the Telegram chat")
	errAccessUnreachable = fmt.Errorf("%w: Telegram rejected the membership lookup", errAccessUnknown)
)

const textLimit = 4096

// Keep the membership retry delay separate from write rate limits. A rate
// limit on membership must not retry a partially delivered event's next part.
type membershipUnavailable struct{ retryAfter time.Duration }

func (e membershipUnavailable) Error() string { return errAccessUnknown.Error() }
func (e membershipUnavailable) Unwrap() error { return errAccessUnknown }

type linkCheckpoints struct {
	store Links
	link  Link
}

func (c linkCheckpoints) LoadCheckpoint(ctx context.Context) (delivery.Checkpoint, error) {
	return c.store.TelegramCheckpoint(ctx, c.link)
}

func (c linkCheckpoints) CompareAndAdvance(ctx context.Context, previous delivery.Checkpoint, seq uint64) (bool, error) {
	return c.store.AdvanceTelegramCheckpoint(ctx, c.link, previous, seq)
}

type roomReader = delivery.ActiveReader[deliveryMarks]

func (w *worker) access(ctx context.Context, chatID int64, owner int64) error {
	_, err := w.accessMember(ctx, chatID, owner)
	return err
}

func (w *worker) accessMember(ctx context.Context, chatID int64, owner int64) (chatMember, error) {
	if owner <= 0 || owner != w.bound.Load() || w.ctx.Err() != nil {
		return chatMember{}, errAccessDenied
	}
	if chatID == owner {
		return chatMember{}, nil
	}
	if chatID >= 0 {
		return chatMember{}, errAccessDenied
	}
	if err := w.pendingChatMigration(chatID); err != nil {
		return chatMember{}, err
	}
	bot, err := w.client.member(ctx, chatID, w.config.BotID)
	if err != nil {
		return chatMember{}, accessError(w.observeChatMigration(chatID, err))
	}
	if !bot.member() || bot.Status == memberRestricted && !bot.CanSendMessages || !w.config.PrivacyOff && !bot.administrator() {
		return chatMember{}, errAccessDenied
	}
	member, err := w.client.member(ctx, chatID, owner)
	if err == nil {
		if member.member() {
			return bot, nil
		}
		return chatMember{}, errAccessDenied
	}
	var migrated chatMigrated
	if bot.administrator() || errors.As(err, &migrated) {
		return chatMember{}, accessError(w.observeChatMigration(chatID, err))
	}
	// Telegram only guarantees getChatMember for other users when the bot
	// is an administrator. The admin list can also positively prove access.
	var rate delivery.RateLimited
	if errors.As(err, &rate) {
		return chatMember{}, accessError(err)
	}
	admins, listErr := w.client.administrators(ctx, chatID)
	if listErr == nil {
		for _, admin := range admins {
			if admin.User.ID == owner && admin.administrator() {
				return bot, nil
			}
		}
		return chatMember{}, errAccessUnknown
	}
	var refusal apiRefusal
	if errors.As(listErr, &refusal) {
		// The fallback may itself require access the non-admin bot lacks.
		return chatMember{}, errAccessUnknown
	}
	return chatMember{}, accessError(w.observeChatMigration(chatID, listErr))
}

func accessError(err error) error {
	var migrated chatMigrated
	if errors.As(err, &migrated) {
		return err
	}
	var refusal apiRefusal
	if errors.As(err, &refusal) {
		switch refusal.code {
		case http.StatusBadRequest:
			return errAccessUnreachable
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return errAccessDenied
		}
	}
	var rate delivery.RateLimited
	if errors.As(err, &rate) {
		return membershipUnavailable{retryAfter: rate.RetryAfter}
	}
	return errAccessUnknown
}

// authorize fences each outgoing write even if it waited for pacing. The
// reader never acquires the room lock, so room operations can stop and join it.
func (w *worker) authorize(ctx context.Context, link Link, generation string) error {
	_, err := w.authorizeMember(ctx, link, generation)
	return err
}

func (w *worker) authorizeMember(ctx context.Context, link Link, generation string) (chatMember, error) {
	bot, err := w.accessMember(ctx, link.ChatID, w.bound.Load())
	if err != nil {
		return chatMember{}, err
	}
	cp, err := w.service.deps.Links.TelegramCheckpoint(ctx, link)
	if err != nil {
		return chatMember{}, err
	}
	if cp.Generation != generation {
		return chatMember{}, delivery.ErrLinkChanged
	}
	return bot, nil
}

// followOutput is called under the room lock.
func (w *worker) followOutput(ctx context.Context, r *room, link Link) error {
	if err := w.access(ctx, link.ChatID, w.bound.Load()); err != nil {
		w.holdForAccess(ctx, r, link, err)
		return err
	}
	base := linkCheckpoints{store: w.service.deps.Links, link: link}
	switch r.closing.state {
	case terminal.CloseKept, terminal.CloseDeleted, terminal.CloseClosed:
		if r.closing.target.link == link {
			cp, err := base.LoadCheckpoint(ctx)
			if err != nil {
				return err
			}
			if cp.Generation == r.closing.target.generation {
				return delivery.ErrLinkChanged
			}
		}
	}
	replay := delivery.Reader{OwnerID: w.owner, ConversationID: link.ConversationID,
		Source: w.service.deps.Conversations, Checkpoints: base}
	err := r.output.Resume(ctx, delivery.RoomResume[deliveryMarks]{
		Parent: w.ctx, Replay: replay, Launch: w.launch,
		OnCheckpoint: func(cp delivery.Checkpoint) {
			target := linkedRoom{link, cp.Generation}
			waiting := r.deliveryDelay.Load()
			if waiting != nil && waiting.linkedRoom != target {
				r.deliveryDelay.CompareAndSwap(waiting, nil)
				w.service.accessEpisodes.Delete(waiting.linkedRoom)
				waiting = nil
			}
			if waiting == nil {
				w.noteOutputAccess(ctx, target, false)
			}
		},
		Run: func(reader *roomReader, checkpoint delivery.Checkpoint) error {
			target := linkedRoom{link, checkpoint.Generation}
			follower := replay
			follower.Checkpoints = outputCheckpoints{linkCheckpoints: base, room: r, target: target,
				recovered: func(ctx context.Context) { w.noteOutputAccess(ctx, target, false) },
			}
			follower.Sink = &outputSink{worker: w, room: r, link: link, generation: checkpoint.Generation, marks: &reader.Data}
			return w.retryOutput(reader.Context, r, target, follower, checkpoint)
		},
	})
	if errors.Is(err, delivery.ErrReaderStopped) {
		return errAccessDenied
	}
	return err
}

type outputSink struct {
	worker             *worker
	room               *room
	link               Link
	generation         string
	refusalAfterPrefix bool
	marks              *deliveryMarks
	plans              map[conversation.Role]planPost
	fileRefusal        fileRefusal
	deferredFileSeq    uint64
	eventSeq           uint64
}

func (s *outputSink) SendEvent(ctx context.Context, current conversation.Conversation, event conversation.Event) delivery.Result {
	if s.eventSeq != event.Seq {
		s.refusalAfterPrefix = false
	}
	s.eventSeq = event.Seq
	history := s.activity()
	if event.Seq != 0 && history.lastConfirmed == event.Seq {
		return delivery.Result{Outcome: delivery.Delivered}
	}
	orphans := s.closeOrphanTools(ctx, event)
	if orphans.Outcome != delivery.Ignored && orphans.Outcome != delivery.Delivered {
		return orphans
	}
	switch event.Type {
	case conversation.EventAgentStatus, conversation.EventAgentCompact:
		// These notices apply their own boundaries after confirmed delivery.
	default:
		history.placement.ApplyBoundary(event.AnchorEvent())
	}
	result := s.sendEvent(ctx, current, event)
	if orphans.Outcome == delivery.Delivered {
		if result.Outcome == delivery.Ignored {
			result = orphans
		} else if result.Outcome != delivery.Delivered {
			result.PartiallyDelivered = true
			s.refusalAfterPrefix = result.Permanent
		}
	}
	if result.Outcome == delivery.Delivered {
		history.lastConfirmed = event.Seq
	}
	return result
}

func (s *outputSink) sendEvent(ctx context.Context, current conversation.Conversation, event conversation.Event) delivery.Result {
	switch event.Type {
	case conversation.EventMessage:
		return s.sendPartnerMessage(ctx, current, event)
	case conversation.EventSandboxMessage:
		return s.sendSandboxMessage(ctx, event)
	case conversation.EventUserInput:
		return s.sendWebInput(ctx, event)
	case conversation.EventMessageRefused:
		return s.sendMessageRefusal(ctx, current, event)
	case conversation.EventAgentStatus:
		return s.sendAgentStatus(ctx, current, event)
	case conversation.EventAgentText:
		return s.sendAgentText(ctx, current, event)
	case conversation.EventOperationState:
		if eventString(event, "kind") == conversation.OperationCancel && eventString(event, "message_id") == "" && event.Role.Valid() {
			agent := agentKindName(chatintegrations.AnswerAgentSpec(current, event))
			if text := chatintegrations.CancelOutcome(eventString(event, "state"), agent); text != "" {
				return s.write(ctx, text, false)
			}
		}
	case conversation.EventAgentFileExport:
		result := s.sendFileExport(ctx, current, event)
		if result.Outcome == delivery.Deferred {
			s.deferredFileSeq = event.Seq
		}
		if result.Permanent {
			s.fileRefusal = fileRefusal{seq: event.Seq, text: fileRefusalText(result.Err)}
		}
		return result
	case conversation.EventAgentTool:
		return s.sendToolActivity(ctx, current, event)
	case conversation.EventAgentTodo:
		return s.sendPlan(ctx, current, event)
	case conversation.EventAgentTurn:
		s.observePlanTurn(current.ID, event)
		if eventString(event, "phase") == "completed" {
			return s.finishActivityTurn(ctx, current, event)
		}
	case conversation.EventAgentCompact:
		return s.sendCompact(ctx, current, event)
	case conversation.EventAgentReasoning:
		return s.sendThinking(ctx, current, event)
	case conversation.EventMessageDelivered, conversation.EventMessageDropped, conversation.EventMessageUnknown:
		s.marks.settle(eventString(event, "message_id"))
		result := s.updatePartnerPost(ctx, event)
		if result.Outcome != delivery.Ignored {
			return result
		}
		return s.sendDeliveryOutcome(ctx, current, event)
	}
	return delivery.Result{Outcome: delivery.Ignored}
}

func (s *outputSink) SendGap(ctx context.Context, _ conversation.Conversation, gap delivery.Gap) delivery.Result {
	s.activity().placement.ClearAnchors()
	text := fmt.Sprintf("Pandbox's retained history no longer includes conversation event %d.", gap.From)
	if gap.From != gap.Through {
		text = fmt.Sprintf("Pandbox's retained history no longer includes conversation events %d–%d.", gap.From, gap.Through)
	}
	result := s.write(ctx, text, false)
	if result.Outcome == delivery.Delivered {
		s.observePlanGap()
	}
	return result
}

func (s *outputSink) SendRefusalNotice(ctx context.Context, _ conversation.Conversation, seq uint64) delivery.Result {
	history := s.activity()
	history.placement.BreakThinking()
	if s.fileRefusal.seq == seq && s.fileRefusal.text != "" {
		return s.write(ctx, s.fileRefusal.text, false)
	}
	result := s.write(ctx, fmt.Sprintf("Pandbox could not deliver conversation event %d in full.", seq), s.refusalAfterPrefix)
	if result.Outcome == delivery.Delivered && history.feed != nil && history.feed.seq == seq {
		history.feed = nil
	}
	return result
}

func (s *outputSink) write(ctx context.Context, text string, visiblePrefix bool) delivery.Result {
	return s.writeRPC(ctx, visiblePrefix, func(ctx context.Context) error {
		_, err := s.worker.client.send(ctx, sendMessage{ChatID: s.room.id, Text: text})
		return err
	})
}

func (s *outputSink) writeRPC(ctx context.Context, visiblePrefix bool, send func(context.Context) error) delivery.Result {
	err := s.worker.write(ctx, s.room, func(ctx context.Context) error {
		for {
			err := s.worker.authorize(ctx, s.link, s.generation)
			if visiblePrefix || !errors.Is(err, errAccessUnknown) {
				return err
			}
			var unavailable membershipUnavailable
			_ = errors.As(err, &unavailable)
			if !wait(ctx, max(time.Second, unavailable.retryAfter)) {
				return ctx.Err()
			}
		}
	}, send)
	return writeResult(err)
}

var errMessagePayloadRefused = errors.New("message content was refused by Telegram")

func ordinaryTextRefused(method, description string) bool {
	if method != "sendMessage" && method != "editMessageText" {
		return false
	}
	switch description {
	case "Bad Request: message is too long", "Bad Request: message text is empty", "Bad Request: message must be non-empty":
		return true
	default:
		return strings.HasPrefix(description, "Bad Request: can't parse entities: ")
	}
}

func writeResult(err error) delivery.Result {
	if err == nil {
		return delivery.Result{Outcome: delivery.Delivered}
	}
	if errors.Is(err, errUnconfirmed) {
		return delivery.Result{Outcome: delivery.Unconfirmed, Err: err}
	}
	var refusal apiRefusal
	if !errors.Is(err, errRichUnsupported) && errors.As(err, &refusal) && accessError(err) == errAccessDenied {
		err = errAccessDenied
	}
	return delivery.Result{Outcome: delivery.Refused, Err: err, Permanent: errors.Is(err, errMessagePayloadRefused)}
}

func roleName(role conversation.Role) string {
	if role == conversation.Peer {
		return "Peer"
	}
	return "Primary"
}

func agentKindName(spec conversation.AgentSpec) string {
	if agent, ok := agents.Lookup(spec.Kind); ok {
		return agent.Label
	}
	return "Agent"
}

func agentName(spec conversation.AgentSpec) string {
	agent, known := agents.Lookup(spec.Kind)
	if !known {
		return "Agent"
	}
	if model, ok := agent.Model(spec.Model); ok {
		return agent.Label + " · " + model.Label
	}
	return agent.Label
}

// Count supplementary characters conservatively as two units and split only
// at rune boundaries. Plain-text sendMessage uses no entity parser.
func textWidth(text string) int {
	var width int
	for _, r := range text {
		width++
		if r > 0xffff {
			width++
		}
	}
	return width
}

func splitText(text string, limit int) []string {
	var parts []string
	var start, width int
	for index, r := range text {
		size := 1
		if r > 0xffff {
			size++
		}
		if width+size > limit {
			parts = append(parts, text[start:index])
			start, width = index, 0
		}
		width += size
	}
	if start < len(text) {
		parts = append(parts, text[start:])
	}
	return parts
}
