package mattermost

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// A receipt is held by the ordered sender while its event is uncheckpointed.
// Cold replay can also look for the marker when the in-memory receipt is gone.
type postReceipt struct {
	intent         time.Time
	confirmed      post
	pending        post
	tooLarge       error
	uploadedFileID string
}

func (r *postReceipt) create(ctx context.Context, c client, p post, key deliveryWriteKey, recovering bool,
	check func(context.Context) error,
	write func(context.Context, func(context.Context) error) error,
) partResult {
	if found, err := r.readback(ctx, c, key, recovering, check); err != nil {
		return partResult{outcome: deliveryUnconfirmed, err: err}
	} else if found.ID != "" {
		return partResult{outcome: deliveryConfirmed, post: found}
	}
	if r.tooLarge != nil {
		return partResult{outcome: deliveryRefused, err: r.tooLarge, permanent: true}
	}
	marker := key.marker()

	if !r.intent.IsZero() {
		p = r.pending
	} else {
		p = markDeliveryPost(p, marker)
	}
	result, uncertainSince, err := writePost(ctx, write, func(ctx context.Context) (post, error) {
		// Only a dispatched request gives the author repair evidence about
		// this post. A pacing or link check can fail without sending it.
		r.pending = p
		created, err := c.createPost(ctx, p)
		if err == nil && (created.ID == "" || (created.ChannelID != "" && created.ChannelID != p.ChannelID)) {
			return post{}, errResponse
		}
		return created, classifyPostRefusal(err, key, p.RootID, false)
	})
	if err == nil {
		preserveCreateMarker(&result, p)
		if len(result.FileIDs) == 0 {
			result.FileIDs = p.FileIDs
		}
		r.confirmed = result
		return partResult{outcome: deliveryConfirmed, post: result}
	}
	if r.intent.IsZero() && !uncertainSince.IsZero() {
		r.intent, r.pending = uncertainSince, p
	}
	if !r.intent.IsZero() {
		return partResult{outcome: deliveryUnconfirmed, err: err}
	}
	if errors.Is(err, statusError(http.StatusRequestEntityTooLarge)) {
		r.tooLarge = err
	}
	return partResult{outcome: deliveryRefused, err: err, permanent: r.tooLarge != nil}
}

func (r *postReceipt) readback(ctx context.Context, c client, key deliveryWriteKey, recovering bool,
	check func(context.Context) error) (post, error) {
	if r.confirmed.ID != "" {
		return r.confirmed, nil
	}
	if r.tooLarge != nil || (!recovering && r.intent.IsZero()) {
		return post{}, nil
	}
	if err := check(ctx); err != nil {
		return post{}, err
	}
	found, err := c.findDeliveryPost(ctx, key.link.ChannelID, key.botID, key.marker(), r.intent)
	if err == nil && found.ID != "" {
		r.confirmed = found
	}
	return found, err
}
