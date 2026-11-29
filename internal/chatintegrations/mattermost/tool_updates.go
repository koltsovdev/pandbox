package mattermost

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/koltsovdev/pandbox/internal/chatintegrations"
	"github.com/koltsovdev/pandbox/internal/conversation"
)

const endedToolColor = "#8a8a8a"

func (s *eventSender) closeOrphanTools(ctx context.Context, event conversation.Event) eventResult {
	if len(s.toolPosts) == 0 || !event.Role.Valid() {
		return nil
	}
	through := event.Generation - 1
	if event.Type == conversation.EventAgentStatus {
		switch eventText(event, "state") {
		case "exited", string(conversation.AgentIdle), string(conversation.AgentStopped):
			if generation, ok := chatintegrations.EventInteger(event.Data["generation"]); ok && generation > 0 {
				through = max(through, int(generation))
			} else if event.Generation > 0 {
				through = event.Generation
			} else {
				through = math.MaxInt
			}
		}
	}
	var result eventResult
	for _, key := range s.toolPostKeys(event.Role) {
		if key.Generation <= 0 || key.Generation > through {
			continue
		}
		part := s.finishOrphanTool(ctx, s.toolPosts[key])
		result = append(result, part)
		if !result.settled() {
			break
		}
		s.forgetTool(key)
	}
	return result
}

func (s *eventSender) finishOrphanTool(ctx context.Context, tool *toolCardPost) partResult {
	tool.clock.stop()
	p := s.toolPostAppearance(tool.post, endedToolColor, "ended without an outcome")
	result := s.editReplayPost(ctx, p.ID, p, func(ctx context.Context, update post) error {
		return s.editToolCard(ctx, tool, update)
	})
	if result.outcome != deliveryRefused {
		return result
	}
	if errors.Is(result.err, statusError(http.StatusNotFound)) ||
		(errors.Is(result.err, statusError(http.StatusForbidden)) && s.postMissing(ctx, p.ID)) {
		return partResult{outcome: deliveryIgnored} // the original card was deleted
	}
	if hasPostError(result.err, http.StatusBadRequest, postEditTimeLimitError) {
		card := newOutputCard("Delivery notice", "#E67E22")
		card.Text = fmt.Sprintf("An update from the agent could not be delivered: Mattermost rejected it (HTTP 400, %s). Delivery continues.", postEditTimeLimitError)
		notice := post{RootID: tool.RootID, Props: map[string]any{"attachments": []outputCard{card}}}
		result = s.createPost(replayPart(ctx, "orphan-notice/"+p.ID), notice, s.write, true)
		result.permanent = false // a failed notice cannot settle the orphan update
	}
	return result
}

type toolConnectionMark struct {
	executionID string
	generation  int
	footer      string
}

func (m toolConnectionMark) matches(key toolCardKey) bool {
	if m.executionID != "" && key.ExecutionID != "" {
		return m.executionID == key.ExecutionID
	}
	return m.generation > 0 && key.Generation == m.generation
}

func (m toolConnectionMark) footerFor(key toolCardKey) string {
	if m.matches(key) {
		return m.footer
	}
	return ""
}

func (s *eventSender) updateToolConnection(event conversation.Event) {
	if !event.Role.Valid() || (event.Generation <= 0 && event.ExecutionID == "") {
		return
	}
	mark := toolConnectionMark{executionID: event.ExecutionID, generation: event.Generation}
	switch eventText(event, "state") {
	case conversation.StreamReconnecting:
		since := "an unknown time"
		if !event.At.IsZero() {
			since = event.At.UTC().Format("15:04:05") + " UTC"
		}
		mark.footer = "connection to the agent lost since " + since
	case conversation.StreamAttached:
	default:
		return
	}
	previous := s.toolStreams[event.Role]
	if previous == mark || (mark.footer == "" && previous.footer == "") {
		return
	}
	if s.toolStreams == nil {
		s.toolStreams = make(map[conversation.Role]toolConnectionMark)
	}
	s.toolStreams[event.Role] = mark
	for _, key := range s.toolPostKeys(event.Role) {
		if mark.matches(key) {
			s.toolPosts[key].clock.mark.Store(&mark.footer)
		}
	}
}

func (s *eventSender) toolPostKeys(role conversation.Role) []toolCardKey {
	var keys []toolCardKey
	for key := range s.toolPosts {
		if key.Role == role {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b toolCardKey) int { return strings.Compare(s.toolPosts[a].ID, s.toolPosts[b].ID) })
	return keys
}

func (s *eventSender) toolPostAppearance(p post, color, footer string) post {
	card := p.Props["attachments"].([]outputCard)[0]
	width := s.postLimit - utf8.RuneCountInString(card.Title) - utf8.RuneCountInString(card.Text)
	if p.Message != "" {
		width -= utf8.RuneCountInString(p.Message) + 2 // role prefix plus blank line
	}
	card.Footer = cutCardText(footer, width)
	if color != "" {
		card.Color = color
	}
	p.Props = maps.Clone(p.Props)
	p.Props["attachments"] = []outputCard{card}
	return p
}

func (s *eventSender) editToolCard(ctx context.Context, tool *toolCardPost, p post) error {
	waited := !tool.clock.order.TryLock()
	if waited {
		tool.clock.order.Lock()
	}
	defer tool.clock.order.Unlock()
	if waited {
		if err := s.checkLink(ctx); err != nil {
			return err
		}
	}
	return s.worker.client.editPost(ctx, tool.ID, p.Message, p.Props)
}
