package mattermost

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/koltsovdev/pandbox/internal/anchorplacement"
	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
	"github.com/koltsovdev/pandbox/internal/credentials"
)

func TestMattermostToolInvocationMarkerIncludesTheWholeIdentity(t *testing.T) {
	key := toolCardKey{ConversationID: "room", Role: conversation.Primary, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "exec", Generation: 1}, ID: "tool"}
	marker := key.invocationMarker("link")
	if marker == "" || marker == key.invocationMarker("next-link") || key.invocationMarker("") != "" {
		t.Fatal("marker was not scoped to the link generation")
	}
	for _, other := range []toolCardKey{
		{ConversationID: "other", Role: conversation.Primary, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "exec", Generation: 1}, ID: "tool"},
		{ConversationID: "room", Role: conversation.Peer, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "exec", Generation: 1}, ID: "tool"},
		{ConversationID: "room", Role: conversation.Primary, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "other", Generation: 1}, ID: "tool"},
		{ConversationID: "room", Role: conversation.Primary, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "exec", Generation: 2}, ID: "tool"},
		{ConversationID: "room", Role: conversation.Primary, Turn: anchorplacement.Turn{ID: "other", ExecutionID: "exec", Generation: 1}, ID: "tool"},
		{ConversationID: "room", Role: conversation.Primary, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "exec", Generation: 1}, ID: "other"},
	} {
		if other.invocationMarker("link") == marker {
			t.Fatalf("different invocation shared the marker: %+v", other)
		}
	}
}

func TestMattermostToolCompletionRecoversOnlyItsExactThreadCard(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*post, *post)
	}{
		{name: "original card"},
		{name: "old unmarked card", change: func(card, _ *post) { delete(card.Props, toolInvocationProp) }},
		{name: "copied by another author", change: func(card, _ *post) { card.UserID = "member" }},
		{name: "copied from another channel", change: func(card, _ *post) { card.ChannelID = "other-channel" }},
		{name: "history read fails"},
		{name: "unusable card", change: corruptToolAttachments},
		{name: "unusable card with confirmed edit", change: corruptToolAttachments},
		{name: "unusable card with failed exact read", change: corruptToolAttachments},
		{name: "unusable card with changed identity", change: corruptToolAttachments},
	} {
		t.Run(test.name, func(t *testing.T) {
			key := toolCardKey{ConversationID: "room", Role: conversation.Peer, Turn: anchorplacement.Turn{ID: "turn", ExecutionID: "exec", Generation: 1}, ID: "tool"}
			marker := key.invocationMarker("link")
			input := "original &lt;input&gt; saved before restart"
			original := post{ID: "original-tool", UserID: "bot", ChannelID: "channel", RootID: "original-root",
				Message: "**Peer**", Props: map[string]any{
					toolInvocationProp: marker, deliveryMarkerProp: "original-write",
					"from_webhook": "true", "override_username": "Original model", "override_icon_url": "https://pandbox.example/agent-icons/claude.png?v=old",
					"attachments": []outputCard{{Fields: []cardField{{Title: "Input", Value: input}}}},
				}}
			root := post{ID: original.RootID, UserID: "bot", ChannelID: "channel", Props: map[string]any{
				threadRoleProp: "peer", threadConversationProp: "room", threadGenerationProp: "link",
			}}
			if test.change != nil {
				test.change(&original, &root)
			}
			ctx := t.Context()
			if strings.HasPrefix(test.name, "unusable card") {
				scope := replayWriteScope{key: deliveryWriteKey{link: Link{ChannelID: "channel"}, botID: "bot", generation: "link", seq: 7, kind: "event"},
					writes: &replayWrites{receipts: make(map[deliveryWriteKey]*postReceipt), threadRoots: make(map[deliveryWriteKey]replayThread)}}
				if test.name == "unusable card with confirmed edit" {
					_, editKey := scope.editReceipt(original.ID)
					original.Props[deliveryEditMarkerProp] = editKey.marker()
				}
				ctx = context.WithValue(ctx, replayWriteContextKey{}, scope)
			}
			writes := make(chan toolFixtureWrite, 3)
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == http.MethodGet && req.URL.Path == "/api/v4/channels/channel/posts":
					if test.name == "history read fails" {
						out.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					query := req.URL.Query()
					if query.Get("collapsedThreads") != "false" || query.Get("skipFetchThreads") != "true" {
						t.Error("lookup did not ask for individual replies")
					}
					if query.Get("before") == "" {
						_ = json.NewEncoder(out).Encode(map[string]any{"order": []string{original.ID}, "posts": map[string]post{original.ID: original}})
					} else {
						_ = json.NewEncoder(out).Encode(map[string]any{"order": []string{}, "posts": map[string]post{}})
					}
				case req.Method == http.MethodGet && req.URL.Path == "/api/v4/posts/original-root":
					_ = json.NewEncoder(out).Encode(root)
				case req.Method == http.MethodGet && req.URL.Path == "/api/v4/posts/original-tool":
					switch test.name {
					case "unusable card with failed exact read":
						out.WriteHeader(http.StatusServiceUnavailable)
					case "unusable card with changed identity":
						current := original
						current.UserID = "somebody-else"
						_ = json.NewEncoder(out).Encode(current)
					default:
						_ = json.NewEncoder(out).Encode(original)
					}
				default:
					var p post
					if err := json.NewDecoder(req.Body).Decode(&p); err != nil {
						t.Errorf("decode post: %v", err)
						out.WriteHeader(http.StatusBadRequest)
						return
					}
					writes <- toolFixtureWrite{post: p, method: req.Method, path: req.URL.Path}
					p.ID = "standalone-tool"
					_ = json.NewEncoder(out).Encode(p)
				}
			}))
			t.Cleanup(server.Close)
			w := &worker{ctx: t.Context(), client: newClient(server.URL, "bot"), service: New(Dependencies{}),
				config: credentials.MattermostConfig{BotID: "bot"}}
			sender := testEventSender(w, "channel")
			sender.generation = "link"
			sender.postLimit = 84
			sender.setAnchor(conversation.Peer, "newer-root")
			room := noticePair()
			completed := conversation.Event{Type: conversation.EventAgentTool, Role: conversation.Peer, Agent: "claude",
				ExecutionID: "exec", Generation: 1, TurnID: "turn", Data: map[string]any{
					"tool_id": "tool", "phase": "completed", "input": "recovered input", "output": strings.Repeat("result ", 20),
				}}
			result := sender.SendEvent(ctx, room, completed)
			if test.name == "unusable card with failed exact read" || test.name == "unusable card with changed identity" {
				if result.Outcome != delivery.Unconfirmed || len(writes) != 0 {
					t.Fatalf("exact card read failure caused a write: %+v", result)
				}
				return
			}
			if test.name == "history read fails" {
				if result.Outcome != delivery.Refused || len(writes) != 0 {
					t.Fatalf("unreadable history caused a write: %+v", result)
				}
				return
			}
			if result.Outcome != delivery.Delivered {
				t.Fatal(result)
			}
			if test.name == "unusable card with confirmed edit" {
				if len(writes) != 0 {
					t.Fatal("confirmed edit received a replacement")
				}
				return
			}
			write := inboundReceive(t, writes)
			if test.name == "unusable card" {
				if write.method != http.MethodPost || write.RootID != root.ID || write.Props[deliveryMarkerProp] == nil || write.PendingPostID == "" {
					t.Fatalf("completion is not a keyed reply under the verified root: %+v", write)
				}
				if replayed := sender.SendEvent(ctx, room, completed); replayed.Outcome != delivery.Delivered {
					t.Fatalf("confirmed standalone completion was not reused: %+v", replayed)
				}
			} else if test.change == nil {
				checkToolCardUpdate(t, write, toolFixtureWrite{post: original}, cardSuccess, "duration unknown")
				card := decodeBudgetTestCard(t, write.post)
				if write.Message != original.Message || write.Props[toolInvocationProp] != marker ||
					write.Props[deliveryMarkerProp] != "original-write" || displayedToolInput(card) != input {
					t.Fatalf("completion lost original card metadata or input: %+v", write)
				}
			} else if write.method != http.MethodPost || write.RootID != "newer-root" || write.Props[toolInvocationProp] != nil {
				t.Fatalf("completion did not use the standalone card: %+v", write)
			}
			if len(writes) != 0 {
				t.Fatal("completion wrote an extra post")
			}
		})
	}
}

func corruptToolAttachments(card, _ *post) { card.Props["attachments"] = "corrupt" }
