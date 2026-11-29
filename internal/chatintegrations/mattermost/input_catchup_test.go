package mattermost

import (
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
	"github.com/koltsovdev/pandbox/internal/session"
)

type historyLinks struct {
	replayLinkStore
	input *InputPosition
}

func (s *historyLinks) MattermostInputPosition(_ context.Context, link Link, generation string) (*InputPosition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if link != s.link || generation != s.cursor.Generation {
		return nil, delivery.ErrLinkChanged
	}
	if s.input == nil {
		return nil, nil
	}
	copy := *s.input
	return &copy, nil
}

func (s *historyLinks) AdvanceMattermostInputPosition(_ context.Context, link Link, generation string, before *InputPosition, next InputPosition) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if link != s.link || generation != s.cursor.Generation || !reflect.DeepEqual(s.input, before) {
		return false, nil
	}
	s.input = &next
	return true, nil
}

type historyConversation struct {
	inboundConversations
	current conversation.Conversation
	cancels chan conversation.OperationRequestInput
}

func (s historyConversation) Get(context.Context, string, string) (conversation.Conversation, error) {
	return s.current, nil
}

func (s historyConversation) RequestOperation(_ context.Context, request conversation.OperationRequestInput) (conversation.Operation, error) {
	s.cancels <- request
	return conversation.Operation{State: conversation.OperationCompleted}, nil
}

type historyMattermost struct {
	mu       sync.Mutex
	list     []post
	readback map[string]post
}

func (s *historyMattermost) put(p post) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.list = append(s.list, p)
	s.readback[p.ID] = p
}

func (s *historyMattermost) ServeHTTP(out http.ResponseWriter, req *http.Request) {
	encode := json.NewEncoder(out).Encode
	switch req.URL.Path {
	case "/api/v4/channels/room":
		_ = encode(channel{ID: "room", Type: "P"})
	case "/api/v4/channels/room/members/new-bot", "/api/v4/channels/room/members/new-owner":
	case "/api/v4/config/client":
		_ = encode(map[string]string{"MaxPostSize": "16383"})
	case "/api/v4/posts":
		_ = encode(post{ID: "published"})
	case "/api/v4/channels/room/posts":
		s.mu.Lock()
		defer s.mu.Unlock()
		query := req.URL.Query()
		anchor := s.readback[query.Get("after")].CreateAt
		limit, _ := strconv.Atoi(query.Get("per_page"))
		list := channelPostList{Posts: make(map[string]post)}
		ordered := slices.Clone(s.list)
		slices.SortStableFunc(ordered, func(a, b post) int { return cmp.Compare(a.CreateAt, b.CreateAt) })
		if query.Get("after") == "" {
			slices.Reverse(ordered)
		}
		for _, p := range ordered {
			if len(list.Order) == limit {
				break
			}
			if p.CreateAt > anchor {
				list.Order = append(list.Order, p.ID)
				list.Posts[p.ID] = p
			}
		}
		_ = encode(list)
	default:
		id, ok := strings.CutPrefix(req.URL.Path, "/api/v4/posts/")
		s.mu.Lock()
		p, found := s.readback[id]
		s.mu.Unlock()
		if ok && found {
			_ = encode(p)
		} else {
			http.NotFound(out, req)
		}
	}
}

func TestMattermostInputCatchupDoesNotStallOnAttachments(t *testing.T) {
	for _, tc := range []struct {
		name       string
		fileStatus int
		partial    bool
		wantNotice string
	}{
		{"file service unavailable", http.StatusServiceUnavailable, false, "could not prepare the attachments"},
		{"upload deadline", 0, false, "ran out of time preparing this post"},
		{"one file refused", http.StatusNotFound, true, "no longer in Mattermost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := &historyMattermost{readback: make(map[string]post)}
			notices := make(chan post, 4)
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/v4/files/bad-file/info", "/api/v4/files/good-file/info":
					id := strings.Split(req.URL.Path, "/")[4]
					if id == "bad-file" && tc.fileStatus != 0 {
						out.WriteHeader(tc.fileStatus)
						return
					}
					size := int64(4)
					_ = json.NewEncoder(out).Encode(fileInfo{ID: id, PostID: "with-file", ChannelID: "room", Name: "notes.txt", Size: &size})
				case "/api/v4/files/bad-file", "/api/v4/files/good-file":
					_, _ = out.Write([]byte("file"))
				case "/api/v4/posts":
					var p post
					if json.NewDecoder(req.Body).Decode(&p) == nil {
						notices <- p
					}
					mm.ServeHTTP(out, req)
				default:
					mm.ServeHTTP(out, req)
				}
			}))
			defer server.Close()
			link := Link{Instance: linkScope(server.URL), ChannelID: "room", ConversationID: "room-conversation"}
			links := &historyLinks{replayLinkStore: replayLinkStore{link: link, cursor: delivery.Checkpoint{Generation: "generation", Seeded: true}},
				input: &InputPosition{CreateAt: 1, PostID: "anchor", After: "anchor"}}
			source := historyConversation{inboundConversations: inboundConversations{input: make(chan conversation.SendRequest, 2)},
				current: conversation.Conversation{ID: link.ConversationID, SessionID: "linked-sandbox", Status: conversation.StatusActive}}
			upload := attachmentUpload(func(_ context.Context, _, _, name string, _ []byte) (string, error) {
				if tc.partial {
					return session.AttachmentPath(name), nil
				}
				return "", context.DeadlineExceeded
			})
			worker := connectMembershipTestWorker(t, New(Dependencies{Links: links, Conversations: source, Attachments: upload}), server.URL)
			mm.put(post{ID: "anchor", ChannelID: "room", UserID: "new-bot", CreateAt: 1})
			withFile := post{ID: "with-file", ChannelID: "room", UserID: "new-owner", FileIDs: []string{"bad-file"}, CreateAt: 2}
			if tc.partial {
				withFile.Message = "Read the available file"
				withFile.FileIDs = append(withFile.FileIDs, "good-file")
			}
			mm.put(withFile)
			mm.put(post{ID: "next", ChannelID: "room", UserID: "new-owner", Message: "ordinary input", CreateAt: 3})
			worker.wakeInput(worker.room("room"), link)
			if notice := inboundReceive(t, notices); !strings.Contains(notice.Message, tc.wantNotice) || notice.ChannelID != "room" {
				t.Fatalf("failure notice = %+v", notice)
			}
			if tc.partial {
				if request := inboundReceive(t, source.input); request.Text != withFile.Message ||
					!slices.Equal(request.Attachments, []string{attachmentName("good-file", "notes.txt")}) {
					t.Fatalf("partial input = %+v", request)
				}
			}
			if request := inboundReceive(t, source.input); request.Text != "ordinary input" || request.IdempotencyKey != worker.key("message", "next") {
				t.Fatalf("next input = %+v", request)
			}
			waitInputPosition(t, links, "next")
			if len(source.input) != 0 || len(notices) != 0 {
				t.Fatal("failed input was sent or posted more than one notice")
			}
		})
	}
}

func TestMattermostInputCatchupCompletesTimestampTieAcrossPages(t *testing.T) {
	mm := &historyMattermost{readback: make(map[string]post)}
	server := httptest.NewServer(mm)
	defer server.Close()
	link := Link{Instance: linkScope(server.URL), ChannelID: "room", ConversationID: "room-conversation"}
	links := &historyLinks{replayLinkStore: replayLinkStore{link: link, cursor: delivery.Checkpoint{Generation: "generation", Seeded: true}},
		input: &InputPosition{CreateAt: 1, PostID: "anchor", After: "anchor"}}
	source := historyConversation{inboundConversations: inboundConversations{input: make(chan conversation.SendRequest, 4)},
		current: conversation.Conversation{ID: link.ConversationID, Status: conversation.StatusActive}}
	worker := connectMembershipTestWorker(t, New(Dependencies{Links: links, Conversations: source}), server.URL)
	mm.put(post{ID: "anchor", ChannelID: "room", UserID: "new-bot", CreateAt: 1})
	mm.put(post{ID: "first", ChannelID: "room", UserID: "new-owner", Message: "first", CreateAt: 2})
	for i := range channelInputPage - 2 {
		mm.put(post{ID: "bot-" + strconv.Itoa(i), ChannelID: "room", UserID: "new-bot", CreateAt: int64(i + 3)})
	}
	for _, id := range []string{"tie-b", "tie-a"} {
		mm.put(post{ID: id, ChannelID: "room", UserID: "new-owner", Message: id, CreateAt: channelInputPage + 1})
	}
	worker.wakeInput(worker.room("room"), link)
	for _, want := range []string{"first", "tie-a", "tie-b"} {
		if got := inboundReceive(t, source.input); got.Text != want {
			t.Fatalf("got %q, want %q", got.Text, want)
		}
	}
	if pos := waitInputPosition(t, links, "tie-b"); pos.After != "bot-"+strconv.Itoa(channelInputPage-3) || len(source.input) != 0 {
		t.Fatalf("tie lost its preceding anchor or repeated input: %+v", pos)
	}
}

func waitInputPosition(t *testing.T, links *historyLinks, id string) InputPosition {
	t.Helper()
	until := time.Now().Add(4 * time.Second)
	for time.Now().Before(until) {
		links.mu.Lock()
		link, generation := links.link, links.cursor.Generation
		links.mu.Unlock()
		position, err := links.MattermostInputPosition(t.Context(), link, generation)
		if err != nil {
			t.Fatal(err)
		}
		if position != nil && position.PostID == id {
			return *position
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("position did not settle through %s", id)
	return InputPosition{}
}

func TestMattermostInputCatchupAcrossReconnectAndRestart(t *testing.T) {
	mm := &historyMattermost{readback: make(map[string]post)}
	server := httptest.NewServer(mm)
	defer server.Close()
	links := &historyLinks{replayLinkStore: replayLinkStore{
		link:   Link{Instance: linkScope(server.URL), ChannelID: "room", ConversationID: "room-conversation"},
		cursor: delivery.Checkpoint{Generation: "generation", Seeded: true},
	}}
	source := historyConversation{
		inboundConversations: inboundConversations{input: make(chan conversation.SendRequest, 10)},
		current:              conversation.Conversation{ID: links.link.ConversationID, CreatedAt: time.UnixMilli(5), Status: conversation.StatusActive},
	}
	service := New(Dependencies{Links: links, Conversations: source})
	worker := connectMembershipTestWorker(t, service, server.URL)
	write := func(id, text string, at int64) {
		mm.put(post{ID: id, ChannelID: "room", UserID: "new-owner", CreateAt: at, Message: text})
	}
	write("anchor", "pre-existing channel use", 10)
	worker.discover()
	waitInputPosition(t, links, "anchor")
	if len(source.input) != 0 {
		t.Fatal("activation replayed old channel posts")
	}

	// No socket wake during the gap. Hello runs the same discover path.
	write("b", "second", 12)
	write("a", "first", 12)
	worker.discover()
	if a, b := inboundReceive(t, source.input), inboundReceive(t, source.input); a.Text != "first" || b.Text != "second" {
		t.Fatalf("same-timestamp recovery = %+v, %+v", a, b)
	}
	if position := waitInputPosition(t, links, "b"); position.After != "anchor" {
		t.Fatalf("lost the read anchor of the tie: %+v", position)
	}

	worker.cancel()
	worker.tasks.Wait()
	write("c", "original", 12) // another post with exactly the saved timestamp
	write("d", "deleted", 13)
	mm.mu.Lock()
	edited, deleted := mm.readback["c"], mm.readback["d"]
	edited.Message, deleted.DeleteAt = "edited", 14
	mm.readback["c"], mm.readback["d"] = edited, deleted
	mm.mu.Unlock()
	worker = connectMembershipTestWorker(t, service, server.URL)
	worker.discover()
	result := inboundReceive(t, source.input)
	if result.Text != "edited" || result.IdempotencyKey != worker.key("message", "c") {
		t.Fatalf("restarted input did not read the edit: %+v", result)
	}
	waitInputPosition(t, links, "d")
	if len(source.input) != 0 {
		t.Fatal("restart repeated settled input or sent a deleted post")
	}
}

func TestMattermostCatchupCancelCannotTargetANewerTurn(t *testing.T) {
	mm := &historyMattermost{readback: make(map[string]post)}
	server := httptest.NewServer(mm)
	defer server.Close()
	mm.put(post{ID: "anchor", ChannelID: "room", UserID: "new-bot", CreateAt: 10})
	mm.put(post{ID: "old-cancel", ChannelID: "room", UserID: "new-owner", CreateAt: 20, Message: "/Cancel"})
	links := &historyLinks{replayLinkStore: replayLinkStore{
		link:   Link{Instance: linkScope(server.URL), ChannelID: "room", ConversationID: "room-conversation"},
		cursor: delivery.Checkpoint{Generation: "generation", Seeded: true},
	}, input: &InputPosition{CreateAt: 10, PostID: "anchor", After: "anchor"}}
	newer := time.UnixMilli(30)
	source := historyConversation{
		inboundConversations: inboundConversations{input: make(chan conversation.SendRequest, 1)},
		cancels:              make(chan conversation.OperationRequestInput, 1),
		current: conversation.Conversation{ID: links.link.ConversationID, CreatedAt: time.UnixMilli(5), Status: conversation.StatusActive,
			Participants: []conversation.Participant{{Role: conversation.Primary, State: conversation.AgentWorking,
				TurnID: "newer-turn", TurnStartedAt: &newer}}},
	}
	worker := connectMembershipTestWorker(t, New(Dependencies{Links: links, Conversations: source}), server.URL)
	worker.discover()
	waitInputPosition(t, links, "old-cancel")
	if len(source.cancels) != 0 || len(source.input) != 0 {
		t.Fatal("old cancel reached the newer turn or was sent as input")
	}

	live := post{ID: "live-cancel", ChannelID: "room", UserID: "new-owner", CreateAt: 40, Message: "cancel"}
	mm.put(live)
	worker.enqueuePost(live)
	select {
	case request := <-source.cancels:
		if request.ExpectedTurnID != "newer-turn" || request.IdempotencyKey != worker.key("cancel", live.ID) {
			t.Fatalf("live cancel was not pinned to its post and turn: %+v", request)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("live cancel never reached its confirmed turn")
	}
	waitInputPosition(t, links, live.ID)
	if len(source.cancels) != 0 {
		t.Fatal("the live and catch-up paths canceled twice")
	}
}

func TestMattermostDurableInputRoutesDuringPauseWithoutAReader(t *testing.T) {
	mm := &historyMattermost{readback: make(map[string]post)}
	server := httptest.NewServer(mm)
	defer server.Close()
	const generation = "generation"
	link := Link{Instance: linkScope(server.URL), ChannelID: "room", ConversationID: "room-conversation"}
	links := &historyLinks{replayLinkStore: replayLinkStore{
		link: link, cursor: delivery.Checkpoint{Generation: generation, Seeded: true},
	}, input: &InputPosition{CreateAt: 1, PostID: "anchor", After: "anchor"}}
	source := historyConversation{
		inboundConversations: inboundConversations{input: make(chan conversation.SendRequest, 2)},
		current: conversation.Conversation{ID: link.ConversationID, Status: conversation.StatusActive,
			Participants: []conversation.Participant{{Role: conversation.Primary}, {Role: conversation.Peer}}},
	}
	worker := connectMembershipTestWorker(t, New(Dependencies{Links: links, Conversations: source}), server.URL)
	room := worker.room(link.ChannelID)
	recovery := worker.recoveryFor(link, generation, worker.boundUser())
	recovery.beginAccessPause(1, outputAccessDenied)
	room.outputRecovery.Store(recovery)

	mm.put(post{ID: "anchor", ChannelID: "room", UserID: "new-bot", CreateAt: 1})
	mm.put(post{ID: "root", ChannelID: "room", UserID: "new-bot", CreateAt: 2, Props: map[string]any{
		threadConversationProp: link.ConversationID, threadGenerationProp: generation, threadRoleProp: string(conversation.Peer),
	}})
	mm.put(post{ID: "stale-root", ChannelID: "room", UserID: "new-bot", CreateAt: 3, Props: map[string]any{
		threadConversationProp: link.ConversationID, threadGenerationProp: "old-generation", threadRoleProp: string(conversation.Peer),
	}})
	mm.put(post{ID: "owner-reply", ChannelID: "room", UserID: "new-owner", RootID: "root", CreateAt: 4, Message: "continue"})
	mm.put(post{ID: "stale-reply", ChannelID: "room", UserID: "new-owner", RootID: "stale-root", CreateAt: 5, Message: "stale"})
	mm.put(post{ID: "foreign-reply", ChannelID: "room", UserID: "foreign", RootID: "root", CreateAt: 6, Message: "foreign"})
	worker.wakeInput(room, link)

	if got := inboundReceive(t, source.input); got.To != conversation.Peer || got.Text != "continue" ||
		got.IdempotencyKey != worker.key("message", "owner-reply") {
		t.Fatalf("durable input during pause: %+v", got)
	}
	waitInputPosition(t, links, "foreign-reply")
	checkpoint, err := links.MattermostCheckpoint(t.Context(), link)
	if err != nil || checkpoint.Seq != 0 || room.output.Reader != nil || !worker.outputPaused(link) || len(source.input) != 0 {
		t.Fatalf("input changed the output reader or sent an unauthorized reply: %+v, %v", checkpoint, err)
	}
}
