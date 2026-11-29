package telegram

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/koltsovdev/pandbox/internal/conversation"
)

type presenceSource struct {
	current atomic.Pointer[conversation.Conversation]
	reads   atomic.Int64
}

func (s *presenceSource) Get(context.Context, string, string) (conversation.Conversation, error) {
	s.reads.Add(1)
	return *s.current.Load(), nil
}

func (*presenceSource) ReleaseWaiter(string, <-chan struct{}) {}

func (*presenceSource) WatchEvents(context.Context, string, string) (<-chan struct{}, error) {
	return nil, nil
}

func TestTelegramTypingMatchesMattermostActiveWorkAndReconnectLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newStatusCardFixture(t, testOwner)
		p := f.presence
		source := &presenceSource{}
		next := func(state conversation.AgentState, stream string, background bool) conversation.Snapshot {
			current := &conversation.Conversation{ID: "room", Status: conversation.StatusActive,
				Participants: []conversation.Participant{{Role: conversation.Peer, State: state, Generation: 1,
					BackgroundOverflow: background, Stream: &conversation.StreamHealth{State: stream},
				}}}
			source.current.Store(current)
			return current.Snapshot()
		}
		p.source = source
		ctx, cancel := context.WithCancel(t.Context())
		updates := make(chan conversation.Snapshot, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.runTyping(ctx, updates)
		}()
		defer func() { cancel(); <-done }()
		updates <- next(conversation.AgentReady, conversation.StreamAttached, false)
		synctest.Wait()
		f.requireWrites("")
		updates <- next(conversation.AgentReady, conversation.StreamAttached, true)
		synctest.Wait()
		f.requireWrites("sendChatAction")

		reconnecting := next(conversation.AgentReady, conversation.StreamReconnecting, true)
		updates <- reconnecting
		time.Sleep(typingInterval)
		synctest.Wait()
		f.requireWrites("sendChatAction")
		time.Sleep(3 * typingInterval)
		synctest.Wait()
		f.requireWrites("sendChatAction sendChatAction")
		time.Sleep(typingInterval)
		synctest.Wait()
		f.requireWrites("")

		updates <- next(conversation.AgentWorking, conversation.StreamAttached, false)
		synctest.Wait()
		f.requireWrites("sendChatAction")
		// A pre-dispatch read fences a completed turn even before the observer catches up.
		next(conversation.AgentReady, conversation.StreamAttached, false)
		time.Sleep(typingInterval)
		synctest.Wait()
		f.requireWrites("")
		if f.links.seq.Load() != 0 {
			t.Fatal("typing advanced replay")
		}
	})
}

func TestTelegramStatusShowsObservedUsageAndHidesPrivateFields(t *testing.T) {
	now := time.Now()
	started := now.Add(-time.Minute)
	zero, duration := int64(0), int64(1250)
	snapshot := conversation.Snapshot{ID: "room", Status: "active", Participants: []conversation.ParticipantSnapshot{
		{Role: conversation.Primary, Agent: conversation.AgentSpec{Kind: "codex"}, State: conversation.AgentWorking,
			Selection: &conversation.RunningSelection{Selection: conversation.Selection{
				Model: "gpt-6.1-sol", Effort: "high", ServiceTier: conversation.ServiceTierFast}},
			Process: &conversation.ProcessInfo{StartedAt: &started}, Stream: &conversation.StreamHealth{State: conversation.StreamAttached},
			NativeConversationID: "agent-thread", LastTurn: &conversation.LastTurn{Status: "failed", Failure: "private error", DurationMS: &duration},
			UsageTotals: conversation.UsageTotals{Usage: conversation.Usage{InputTokens: &zero}, Incomplete: []string{"input_tokens"}}},
		{Role: conversation.Peer, Agent: conversation.AgentSpec{Kind: "claude"}, State: conversation.AgentRestarting,
			Stream: &conversation.StreamHealth{State: conversation.StreamReconnecting}},
	}}
	text := statusText(snapshot, "himalia", now)
	for _, want := range []string{"Primary · Codex", "Peer · Claude", "Project · /workspace/repo", "Activity · Working", "Uptime · 1m0s",
		"Tokens In · ≈0 (incomplete)", "Tokens Out · unknown", "Model · GPT-6.1 Sol", "Version · unknown",
		"Reasoning · High", "Sandbox · himalia", "Speed · ⚡ Fast", "Thread · agent-thread",
		"Last turn · failed · 1.3s", "Observation · observation unavailable", "Connection to the agent · lost, reconnecting",
		"Connection to Pandbox · connected"} {
		if !strings.Contains(text, want) {
			t.Errorf("status missing %q: %s", want, text)
		}
	}
	t.Logf("Status payload:\n%s", text)
	if strings.Contains(text, "private error") {
		t.Fatalf("status published private metadata: %s", text)
	}
}
