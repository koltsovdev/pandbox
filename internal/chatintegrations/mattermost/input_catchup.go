package mattermost

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
)

const channelInputPage = 200
const inputPreparationTimeoutNotice = "Pandbox ran out of time preparing this post. Your post was not sent to the agent."

var errInputPage = errors.New("could not verify a complete Mattermost input page")
var errInputPositionMoved = errors.New("the Mattermost input position changed")

func (w *worker) newestInputPosition(ctx context.Context, channel string) (InputPosition, error) {
	list, err := w.client.channelPosts(ctx, channel, "", 1)
	if err != nil {
		return InputPosition{}, err
	}
	for _, id := range list.Order {
		p := list.Posts[id]
		if p.ID == id && p.CreateAt > 0 && p.ChannelID == channel {
			return InputPosition{CreateAt: p.CreateAt, PostID: p.ID, After: p.ID}, nil
		}
	}
	return InputPosition{}, errInputPage
}

func (w *worker) readChannelInput(r *room, event post, store InputPositions) {
	author := w.boundUser()
	ctx, cancel := context.WithTimeout(w.ctx, inboundTimeout)
	link, err := w.link(ctx, r)
	generation, generationErr := w.roomGeneration(ctx, r, link)
	cancel()
	if errors.Is(err, ErrNoLink) {
		command := commandWord(event)
		if event.ID != "" && event.RootID == "" && (command == "new" || w.service.deps.Connections != nil && (command == "connect" || command == "disconnect")) {
			w.onPost(r, event)
		}
		return
	}
	if err != nil || generationErr != nil {
		return // discovery or the next wake retries from the stored boundary
	}
	target := commandTarget{post: post{ChannelID: r.id, UserID: author}, link: link, generation: generation}
	for delay := time.Second; w.ctx.Err() == nil; delay = min(delay*2, 30*time.Second) {
		err := w.catchUpChannelInput(r, store, target)
		if err == nil || errors.Is(err, errRoomAccessDenied) || errors.Is(err, delivery.ErrLinkChanged) || !wait(w.ctx, delay) {
			return
		}
	}
}

func (w *worker) catchUpChannelInput(r *room, store InputPositions, target commandTarget) error {
	ctx, cancel := context.WithTimeout(w.ctx, inboundTimeout)
	defer cancel()
	if err := w.checkCommandTarget(ctx, r, target); err != nil {
		return err
	}
	position, err := store.MattermostInputPosition(ctx, target.link, target.generation)
	if err != nil {
		return err
	}
	if position == nil {
		// The old record has no boundary. Like Legacy, start at the current
		// newest post and do not import previous use of the channel.
		newest, err := w.newestInputPosition(ctx, r.id)
		if err != nil {
			return err
		}
		return saveInputPosition(ctx, store, target, nil, newest)
	}

	anchor := position.anchor()
	for {
		pageCtx, stopPage := context.WithTimeout(w.ctx, inboundTimeout)
		posts, full, err := w.channelInputPage(pageCtx, r.id, anchor)
		stopPage()
		if err != nil {
			return err
		}
		for _, source := range posts {
			if position.passed(source) {
				continue
			}
			next := position.advance(source)
			if err := w.settleChannelPost(r, store, target, position, next, source); err != nil {
				return err
			}
			*position = next
		}
		if !full {
			return nil
		}
		if len(posts) == 0 || posts[len(posts)-1].ID == anchor {
			return errInputPage
		}
		anchor = posts[len(posts)-1].ID
	}
}

// Mattermost's after parameter compares create_at strictly. Read again from
// the last timestamp before a tie, and hold back the last group on a full page.
func (w *worker) channelInputPage(ctx context.Context, channel, anchor string) ([]post, bool, error) {
	list, err := w.client.channelPosts(ctx, channel, anchor, channelInputPage)
	if err != nil {
		return nil, false, err
	}
	full := len(list.Order) >= channelInputPage
	posts := make([]post, 0, len(list.Order))
	for _, id := range list.Order {
		p := list.Posts[id]
		if p.ID != id || p.CreateAt <= 0 || p.ChannelID != channel {
			return nil, false, errInputPage
		}
		posts = append(posts, p)
	}
	slices.SortFunc(posts, func(a, b post) int {
		if a.CreateAt < b.CreateAt {
			return -1
		}
		if a.CreateAt > b.CreateAt {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	if full && len(posts) > 0 {
		last := posts[len(posts)-1].CreateAt
		for len(posts) > 0 && posts[len(posts)-1].CreateAt == last {
			posts = posts[:len(posts)-1]
		}
	}
	return posts, full, nil
}

func (w *worker) settleChannelPost(r *room, store InputPositions, target commandTarget,
	previous *InputPosition, next InputPosition, source post) error {
	ctx, cancel := context.WithTimeout(w.ctx, inboundTimeout)
	defer cancel()
	if !w.authorized(target.post.UserID) {
		return errRoomAccessDenied
	}
	if source.UserID != target.post.UserID || !ordinaryPost(source) {
		return saveInputPosition(ctx, store, target, previous, next)
	}
	p, err := w.currentPost(ctx, source)
	if err != nil {
		return err
	}
	if p.ID == "" {
		return saveInputPosition(ctx, store, target, previous, next)
	}
	target.post = p
	if err := w.checkCommandTarget(ctx, r, target); err != nil {
		return err
	}
	command := commandWord(p)
	if command == "disconnect" && p.RootID == "" && w.service.deps.Connections != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		if err := saveInputPosition(ctx, store, target, previous, next); err != nil {
			return err
		}
		if w.disconnectChat(ctx, r, target) == nil {
			return delivery.ErrLinkChanged
		}
		return nil
	}
	if command == "recap" && p.RootID == "" {
		// Settle the non-idempotent command before applying it. A restart
		// may lose an interrupted toggle, but will not toggle it back.
		r.mu.Lock()
		defer r.mu.Unlock()
		if err := saveInputPosition(ctx, store, target, previous, next); err != nil {
			return err
		}
		w.toggleRecap(ctx, r, target.link, target.generation, p.UserID)
		return nil
	}
	if priorityCommand(p, command) {
		for {
			done, joined := w.startPriorityCommand(r, p, command, &target)
			select {
			case <-w.ctx.Done():
				return w.ctx.Err()
			case <-done:
			}
			if !joined {
				break
			}
			// A live task may have ended before admission, for example on
			// a transient post read. Admitted tasks retain their post key.
		}
	} else {
		r.mu.Lock()
		link, send, err := w.routePost(ctx, r, p)
		r.mu.Unlock()
		if err != nil {
			return err
		}
		if send {
			if link != target.link {
				return delivery.ErrLinkChanged
			}
			if err := w.deliverRoomPost(ctx, r, target, p); err != nil {
				var preparation inputPreparationError
				if !errors.As(err, &preparation) {
					return err
				}
				if err := w.notifyInputPreparationFailure(r, target, preparation); err != nil {
					return err
				}
			}
		}
	}
	// A slow send or command must not give its expired preparation budget
	// to the position CAS.
	saveCtx, stopSave := context.WithTimeout(w.ctx, inboundTimeout)
	defer stopSave()
	return saveInputPosition(saveCtx, store, target, previous, next)
}

func (w *worker) notifyInputPreparationFailure(r *room, target commandTarget, failure inputPreparationError) error {
	ctx, cancel := context.WithTimeout(w.ctx, inboundTimeout)
	defer cancel()
	if err := w.checkCommandTarget(ctx, r, target); err != nil {
		return err
	}
	text := attachmentNotice(failure)
	if errors.Is(failure, context.DeadlineExceeded) {
		text = inputPreparationTimeoutNotice
	}
	w.say(ctx, r.id, text)
	return nil
}

func saveInputPosition(ctx context.Context, store InputPositions, target commandTarget, previous *InputPosition, next InputPosition) error {
	saved, err := store.AdvanceMattermostInputPosition(ctx, target.link, target.generation, previous, next)
	if err == nil && !saved {
		err = errInputPositionMoved
	}
	return err
}
