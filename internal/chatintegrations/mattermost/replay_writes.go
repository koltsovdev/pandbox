package mattermost

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
)

type replayWriteContextKey struct{}

type replayWriteScope struct {
	key    deliveryWriteKey
	writes *replayWrites
}

type replayThread struct {
	root   string
	opened bool // the event created this Working root
}

// Only the ordered reader uses the receipts. A replacement worker joins the
// previous reader before using the same link's in-memory state.
type replayWrites struct {
	seq                uint64
	recovering         bool
	receipts           map[deliveryWriteKey]*postReceipt
	threadRoots        map[deliveryWriteKey]replayThread
	textAuthor         *answerIdentity
	rejection          contentRejection
	replacement        bool
	replacementChecked bool
}

func (w *replayWrites) settledThrough(seq uint64) {
	if w.seq <= seq {
		w.recovering = false
		clear(w.receipts)
		clear(w.threadRoots)
		w.textAuthor = nil
		w.rejection = contentRejection{}
		w.replacement = false
		w.replacementChecked = false
	}
}

func (s replayWriteScope) receipt(part string) (*postReceipt, deliveryWriteKey) {
	key := s.key
	key.part = part
	receipt := s.writes.receipts[key]
	if receipt == nil {
		receipt = &postReceipt{}
		s.writes.receipts[key] = receipt
	}
	return receipt, key
}

func replayTextPart(ctx context.Context, index int, text string) context.Context {
	if _, ok := ctx.Value(replayWriteContextKey{}).(replayWriteScope); !ok {
		return ctx
	}
	digest := sha256.Sum256([]byte(text))
	return replayPart(ctx, fmt.Sprintf("text/%d/%x", index, digest[:16]))
}

func replayPart(ctx context.Context, part string) context.Context {
	scope, ok := ctx.Value(replayWriteContextKey{}).(replayWriteScope)
	if !ok {
		return ctx
	}
	if scope.key.part != "" {
		part = scope.key.part + "/" + part
	}
	scope.key.part = part
	return context.WithValue(ctx, replayWriteContextKey{}, scope)
}

type replaySink struct {
	*eventSender
	key    deliveryWriteKey
	writes *replayWrites
}

func (s replaySink) scoped(ctx context.Context, seq uint64, kind string) context.Context {
	if s.writes.seq != seq {
		s.writes.seq = seq
		clear(s.writes.receipts)
		clear(s.writes.threadRoots)
		s.writes.textAuthor = nil
		s.writes.rejection = contentRejection{}
		s.writes.replacement = false
		s.writes.replacementChecked = false
	}
	key := s.key
	key.seq, key.kind = seq, kind
	return context.WithValue(ctx, replayWriteContextKey{}, replayWriteScope{key: key, writes: s.writes})
}

func (s replaySink) SendGap(ctx context.Context, current conversation.Conversation, gap delivery.Gap) delivery.Result {
	return s.eventSender.SendGap(s.scoped(ctx, gap.Through, "retention-gap"), current, gap)
}

func (s replaySink) SendRefusalNotice(ctx context.Context, current conversation.Conversation, seq uint64) delivery.Result {
	return s.eventSender.SendRefusalNotice(s.scoped(ctx, seq, "refusal"), current, seq)
}

func (s replaySink) NotifyDeferred(ctx context.Context, seq uint64, err error) {
	s.eventSender.NotifyDeferred(s.scoped(ctx, seq, "waiting"), seq, err)
}
