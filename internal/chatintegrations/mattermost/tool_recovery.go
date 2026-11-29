package mattermost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/conversation"
)

const toolInvocationProp = "pandbox_tool_invocation"

type toolRootMismatch string

func (toolRootMismatch) Error() string { return "Mattermost tool card belongs to a different thread" }

func (key toolCardKey) invocationMarker(linkGeneration string) string {
	if linkGeneration == "" || key.ConversationID == "" || !key.Role.Valid() ||
		key.ExecutionID == "" || key.Generation <= 0 || key.Turn.ID == "" || key.ID == "" {
		return ""
	}
	// Include every invocation component while keeping runtime identifiers
	// out of readable post metadata. Quoting makes the tuple unambiguous.
	hash := sha256.Sum256(fmt.Appendf(nil, "%q\n%q\n%q\n%q\n%d\n%q\n%q",
		linkGeneration, key.ConversationID, key.Role, key.ExecutionID, key.Generation, key.Turn.ID, key.ID))
	return "v1-" + hex.EncodeToString(hash[:])
}

func (s *eventSender) recoverToolCard(ctx context.Context, key toolCardKey) (*toolCardPost, error) {
	marker := key.invocationMarker(s.generation)
	if marker == "" {
		return nil, nil
	}
	botID := s.worker.config.BotID
	if botID == "" {
		return nil, nil
	}
	if s.checkLink == nil {
		return nil, errOutputSenderUnconfigured
	}
	if err := s.checkLink(ctx); err != nil {
		return nil, err
	}
	found, err := s.worker.client.findChannelPost(ctx, s.channelID, botID, time.Time{}, func(p post) bool {
		return p.Props[toolInvocationProp] == marker && p.Type == "" && p.DeleteAt == 0 &&
			p.RootID != "" && p.RootID != p.ID
	})
	if err != nil || found.ID == "" {
		return nil, err
	}
	root, err := s.worker.client.getPost(ctx, found.RootID)
	if hasPostError(err, http.StatusNotFound, missingPostError) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if root.ID != found.RootID || root.RootID != "" || root.DeleteAt != 0 || root.Type != "" ||
		root.UserID != botID || root.ChannelID != s.channelID ||
		root.Props[threadConversationProp] != key.ConversationID {
		return nil, errResponse
	}
	role, _ := root.Props[threadRoleProp].(string)
	generation, _ := root.Props[threadGenerationProp].(string)
	// A neutral notice needs positive evidence of a mismatch. Incomplete
	// identity metadata leaves the ordered reader at the same event.
	if !conversation.Role(role).Valid() || generation == "" || strings.TrimSpace(generation) != generation {
		return nil, errResponse
	}
	if conversation.Role(role) != key.Role || generation != s.generation {
		return nil, toolRootMismatch(root.ID)
	}
	raw, err := json.Marshal(found.Props["attachments"])
	var cards []outputCard
	if err != nil || json.Unmarshal(raw, &cards) != nil || len(cards) != 1 {
		return &toolCardPost{post: found, unusable: true}, nil
	}
	props := maps.Clone(found.Props)
	delete(props, "attachments")
	return &toolCardPost{
		post: found, name: displayedToolName(cards[0]), input: displayedToolInput(cards[0]),
		identity: answerIdentity{prefix: found.Message, props: props},
		clock:    &toolClock{},
	}, nil
}

func (s *eventSender) unusableToolCompletionConfirmed(ctx context.Context, found post) (bool, error) {
	scope, ok := ctx.Value(replayWriteContextKey{}).(replayWriteScope)
	if !ok {
		return false, nil
	}
	receipt, key := scope.editReceipt(found.ID)
	if receipt.confirmed.ID != "" {
		return true, nil
	}
	if err := s.checkLink(ctx); err != nil {
		return false, err
	}
	current, err := s.worker.client.getPost(ctx, found.ID)
	if hasPostError(err, http.StatusNotFound, missingPostError) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if current.ID != found.ID || current.ChannelID != s.channelID || current.UserID != key.botID ||
		current.RootID != found.RootID || current.DeleteAt != 0 || current.Type != "" ||
		current.Props[toolInvocationProp] != found.Props[toolInvocationProp] {
		return false, errResponse
	}
	return current.Props[deliveryEditMarkerProp] == key.marker(), nil
}

func toolCompletionReplacement(ctx context.Context, id string) context.Context {
	scope, ok := ctx.Value(replayWriteContextKey{}).(replayWriteScope)
	if !ok {
		return ctx
	}
	scope.key.kind = "tool-completion-replacement"
	return replayPart(context.WithValue(ctx, replayWriteContextKey{}, scope), id)
}
