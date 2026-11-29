package telegram

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
	"github.com/koltsovdev/pandbox/internal/installation"
)

func TestTelegramThinkingDetailsOffKeepsOnePostPerRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := []conversation.Event{
			thinkingEvent(1, "private first block"),
			thinkingEvent(2, strings.Repeat("private 🛠 block ", textLimit)),
			{Seq: 3, Type: conversation.EventAgentContext},
			thinkingEvent(4, "private third block"),
			agentText(5, "answer"),
			thinkingEvent(6, "new run"),
			thinkingEvent(7, "one more"),
		}
		f := setupChatFixture(t, events...)
		f.worker.presentation.Store(&installation.ChatPresentation{AuthorDisplay: installation.ChatAuthorBot})
		edits := trackPresentationEdits(t, f)
		f.worker.checkLinkedChat(testGroup)
		<-f.worker.room(testGroup).output.Reader.Done
		if f.links.seq.Load() != 7 || len(*edits) != 0 || len(f.posted) != 3 {
			t.Fatalf("checkpoint=%d edits=%d posts=%d", f.links.seq.Load(), len(*edits), len(f.posted))
		}
		for i, want := range []string{"Thinking", "answer", "Thinking"} {
			if p := f.posted[i]; p.Text != want || len(p.Entities) != 0 {
				t.Fatalf("post %d = %+v", i, p)
			}
		}
	})
}

func TestTelegramAuthorLineAndThinkingKeepTheirOriginalPresentationOnEdit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setupChatFixture(t)
		edits := trackPresentationEdits(t, f)
		current := f.source.current
		current.Participants[0].Spec = conversation.AgentSpec{Kind: "claude", Model: "claude-opus-5-5", Effort: "max"}
		sink := testOutputSink(f)
		send := func(event conversation.Event) {
			event.Agent = "claude"
			if got := sink.SendEvent(t.Context(), current, event); got.Outcome != delivery.Delivered {
				t.Fatalf("event %d: %+v", event.Seq, got)
			}
		}
		send(agentText(1, "answer"))
		current.Participants = append(current.Participants, conversation.Participant{Role: conversation.Peer})
		send(thinkingEvent(2, "visible first block"))
		f.worker.presentation.Store(&installation.ChatPresentation{AuthorDisplay: installation.ChatAuthorBot})
		send(thinkingEvent(3, "visible second block"))
		send(agentText(4, "plain answer"))
		send(thinkingEvent(5, "hidden first block"))
		const solo = "Claude Code · Opus 5.5"
		const pair = "Primary · Claude Code · Opus 5.5"
		for i, want := range []struct{ label, body string }{
			{solo, "answer"}, {pair, "Thinking\n\nvisible first block"}, {"", "plain answer"}, {"", "Thinking"},
		} {
			line := authorLine(want.label)
			if p := f.posted[i]; p.Text != line.prefix()+want.body || !slices.Equal(p.Entities, line.entities()) {
				t.Fatalf("post %d = %+v", i, p)
			}
		}
		if len(*edits) != 1 {
			t.Fatalf("unexpected edits: %+v", *edits)
		}
		edit := (*edits)[0]
		if edit.MessageID != 2 || edit.Text != pair+"\n\nThinking\n\nvisible first block\n\nvisible second block" ||
			!slices.Equal(edit.Entities, []agentTextEntity{{Type: "bold", Length: textWidth(pair)}}) {
			t.Fatalf("edit changed original presentation: %+v", edit)
		}
	})
}

type presentationEdit struct {
	MessageID int64             `json:"message_id"`
	Text      string            `json:"text"`
	Entities  []agentTextEntity `json:"entities"`
}

func trackPresentationEdits(t *testing.T, f *chatFixture) *[]presentationEdit {
	t.Helper()
	var edits []presentationEdit
	f.worker.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(req.URL.Path, "/editMessageText") {
			return f.request(req)
		}
		var edit presentationEdit
		if err := json.NewDecoder(req.Body).Decode(&edit); err != nil {
			t.Fatal(err)
		}
		edits = append(edits, edit)
		return botOK(message{ID: edit.MessageID, Chat: chat{ID: testGroup}})
	})
	return &edits
}
