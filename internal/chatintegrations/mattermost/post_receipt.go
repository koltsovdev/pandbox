package mattermost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"time"
)

const (
	deliveryMarkerProp         = "pandbox_delivery"
	deliveryLookupPages        = 25
	deliveryLookupPageSize     = 200
	deliveryLookupBudget       = 30 * time.Second
	deliveryLookupIntentMargin = 10 * time.Minute
)

// A write key names a logical operation, including the branch of a split or
// fallback. Neither an HTTP attempt nor the current rendering names a write.
type deliveryWriteKey struct {
	link       Link
	generation string
	botID      string
	seq        uint64
	kind       string
	part       string
}

func (key deliveryWriteKey) marker() string {
	hash := sha256.New()
	_, _ = fmt.Fprintf(hash, "%q\n%q\n%q\n%q\n%q\n%d\n%q\n%q",
		key.link.Instance, key.link.ChannelID, key.link.ConversationID, key.generation,
		key.botID, key.seq, key.kind, key.part)
	return "v1-" + hex.EncodeToString(hash.Sum(nil)[:16])
}

func markDeliveryPost(p post, marker string) post {
	if p.Props == nil {
		p.Props = make(map[string]any, 1)
	} else {
		p.Props = maps.Clone(p.Props)
	}
	p.Props[deliveryMarkerProp] = marker
	p.PendingPostID = "pandbox-delivery-" + marker
	return p
}

func (c client) findDeliveryPost(ctx context.Context, channelID, botID, marker string, intent time.Time) (post, error) {
	return c.findChannelPost(ctx, channelID, botID, intent, func(p post) bool {
		return p.DeleteAt == 0 && p.Props[deliveryMarkerProp] == marker
	})
}

func (c client) findChannelPost(ctx context.Context, channelID, botID string, intent time.Time, match func(post) bool) (post, error) {
	budget, cancel := context.WithTimeout(ctx, deliveryLookupBudget)
	defer cancel()

	query := url.Values{
		"per_page":         {strconv.Itoa(deliveryLookupPageSize)},
		"skipFetchThreads": {"true"},
		"collapsedThreads": {"false"},
	}
	seen := make(map[string]struct{}, deliveryLookupPages)
	for range deliveryLookupPages {
		page, err := c.readChannelPosts(budget, channelID, query)
		if err != nil {
			return post{}, err
		}
		if page.Order == nil || page.Posts == nil {
			return post{}, errResponse
		}
		if len(page.Order) == 0 {
			return post{}, nil
		}
		var oldest int64
		for _, id := range page.Order {
			item, ok := page.Posts[id]
			if !ok || id == "" || id != item.ID {
				return post{}, errResponse
			}
			if item.ChannelID == channelID && item.UserID == botID &&
				match(item) {
				return item, nil
			}
			if item.CreateAt > 0 && (oldest == 0 || item.CreateAt < oldest) {
				oldest = item.CreateAt
			}
		}
		if oldest > 0 && !intent.IsZero() && oldest < intent.Add(-deliveryLookupIntentMargin).UnixMilli() {
			return post{}, nil
		}
		before := page.Order[len(page.Order)-1]
		if _, duplicate := seen[before]; duplicate {
			return post{}, errResponse
		}
		seen[before] = struct{}{}
		query.Set("before", before)
	}
	return post{}, nil
}
