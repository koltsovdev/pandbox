package mattermost

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
)

func TestMattermostOutputAutomaticallyRecoversAccess(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		wake    bool
		partial bool
		lostAck bool
	}{
		{name: "timer before first post"},
		{name: "foreign post after first chunk", wake: true, partial: true},
		{name: "bot post after lost ACK", wake: true, lostAck: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const server = "https://mattermost.invalid"
				source := &roomInputConversations{
					restartConversations: &restartConversations{
						wake: make(chan struct{}), current: conversation.Conversation{ID: "room", Status: conversation.StatusStopped},
					},
					input: make(chan conversation.SendRequest, 4),
				}
				source.publish(1, "abcd")
				link := Link{Instance: linkScope(server), ChannelID: "channel", ConversationID: "room"}
				store := &replayLinkStore{link: link, cursor: delivery.Checkpoint{Generation: "link", Seeded: true}}
				w := connectMembershipTestWorker(t, New(Dependencies{Links: store, Conversations: source}), server)
				w.outputPacer = delivery.NewPacer(0, nil)
				var restored, lostOwner atomic.Bool
				var outputMu sync.Mutex
				var sent []post
				var history []post
				var notices []string
				var denied bool
				w.client.http.Transport = fileTestTransport(func(req *http.Request) (*http.Response, error) {
					outputMu.Lock()
					defer outputMu.Unlock()
					switch req.URL.Path {
					case "/api/v4/channels/channel":
						return receiptResponse(t, channel{ID: "channel", Name: "work", Type: "P"}), nil
					case "/api/v4/channels/channel/members/new-owner":
						if lostOwner.Load() {
							return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
						}
						fallthrough
					case "/api/v4/channels/channel/members/new-bot":
						return receiptResponse(t, nil), nil
					case "/api/v4/config/client":
						limit := "16383"
						if scenario.partial {
							limit = "2"
						}
						return receiptResponse(t, map[string]string{"MaxPostSize": limit}), nil
					case "/api/v4/channels/channel/posts":
						if scenario.lostAck && len(history) != 0 && !restored.Load() {
							return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
						}
						if req.URL.Query().Get("before") != "" {
							return receiptResponse(t, receiptPage()), nil
						}
						return receiptResponse(t, receiptPage(history...)), nil
					case "/api/v4/channels/direct":
						var users []string
						if err := json.NewDecoder(req.Body).Decode(&users); err != nil || !slices.Equal(users, []string{"new-bot", "new-owner"}) {
							t.Fatalf("DM addressed to %v: %v", users, err)
						}
						return receiptResponse(t, channel{ID: "direct", Type: "D"}), nil
					case "/api/v4/posts/owner-input":
						return receiptResponse(t, post{ID: "owner-input", ChannelID: "channel", UserID: "new-owner", Message: "keep working"}), nil
					case "/api/v4/posts":
						var p post
						if err := json.NewDecoder(req.Body).Decode(&p); err != nil {
							t.Fatal(err)
						}
						if p.ChannelID == "direct" {
							notices = append(notices, p.Message)
							p.ID = "notice"
							return receiptResponse(t, p), nil
						}
						sent = append(sent, p)
						if !restored.Load() && !scenario.lostAck && (!scenario.partial || p.Message == "cd") {
							denied = true
							return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
						}
						p.ID, p.UserID = p.PendingPostID, "new-bot"
						history = append(history, p)
						if scenario.lostAck && !restored.Load() {
							return nil, errors.New("lost post acknowledgment")
						}
						return receiptResponse(t, p), nil
					}
					t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
					return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
				})
				observed := func() ([]post, []string, bool) {
					outputMu.Lock()
					defer outputMu.Unlock()
					return slices.Clone(sent), slices.Clone(notices), denied
				}
				r := w.room(link.ChannelID)
				if err := w.resumeReader(t.Context(), r, link); err != nil {
					t.Fatal(err)
				}
				defer r.output.Stop()
				if scenario.lostAck {
					time.Sleep(3 * time.Second)
				}
				synctest.Wait()
				calls, messages, deniedAccess := observed()
				if !w.outputPaused(link) || len(messages) != 1 || (!scenario.lostAck && !deniedAccess) {
					t.Fatalf("access pause=%t denied=%t notices=%q posts=%+v", w.outputPaused(link), deniedAccess, messages, calls)
				}
				if messages[0] != outputPauseNotice("~work", outputAccessDenied) {
					t.Fatalf("pause notice: %q", messages[0])
				}
				before := len(calls)
				if cursor, _ := store.MattermostCheckpoint(t.Context(), link); cursor.Seq != 0 {
					t.Fatalf("checkpoint advanced while output paused: %+v", cursor)
				}
				w.onPost(r, post{ID: "owner-input", ChannelID: r.id, UserID: "new-owner", Message: "keep working"})
				if p := inboundReceive(t, source.input); p.Text != "keep working" {
					t.Fatalf("paused input: %+v", p)
				}
				lostOwner.Store(true)
				w.onPost(r, post{ID: "former-owner-input", ChannelID: r.id, UserID: "new-owner", Message: "do not send"})
				lostOwner.Store(false)
				calls, _, _ = observed()
				if len(source.input) != 0 || len(calls) != before {
					t.Fatal("input without membership reached the agent or resumed output")
				}
				restored.Store(true)
				w.enqueuePost(post{ID: "unrelated", ChannelID: "other", UserID: "foreign"})
				synctest.Wait()
				calls, messages, _ = observed()
				if len(calls) != before || len(messages) != 1 {
					t.Fatal("an unrelated channel resumed output")
				}
				started := time.Now()
				if scenario.wake {
					author := "foreign"
					if scenario.lostAck {
						author = "new-bot"
					}
					w.enqueuePost(post{ID: "wake", ChannelID: r.id, UserID: author})
				} else {
					time.Sleep(outputAccessProbe - time.Second)
					synctest.Wait()
					calls, _, _ = observed()
					if len(calls) != before {
						t.Fatal("the five-minute probe ran early")
					}
				}
				<-r.output.Reader.Done
				if scenario.wake && time.Since(started) != 0 {
					t.Fatalf("post did not wake the reader immediately: %s", time.Since(started))
				}
				if !r.output.Reader.Drained() || w.outputPaused(link) || len(notices) != 2 ||
					notices[1] != outputResumeNotice("~work") || len(source.input) != 0 {
					t.Fatalf("recovery paused=%t notices=%q drained=%t", w.outputPaused(link), notices, r.output.Reader.Drained())
				}
				cursor, err := store.MattermostCheckpoint(t.Context(), link)
				if err != nil || cursor.Seq != 1 {
					t.Fatalf("checkpoint after recovery: %+v %v", cursor, err)
				}
				if scenario.partial {
					if len(sent) != 3 || sent[0].Message != "ab" || sent[1].Message != "cd" ||
						sent[2].Message != "cd" || sent[1].PendingPostID != sent[2].PendingPostID {
						t.Fatalf("replay repeated or lost the acknowledged prefix: %+v", sent)
					}
				} else if scenario.lostAck && len(sent) != 1 {
					t.Fatalf("delivered marker was posted again: %+v", sent)
				}
			})
		})
	}
}
