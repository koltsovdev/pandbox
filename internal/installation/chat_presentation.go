package installation

import (
	"context"
	"errors"
)

type ChatProvider string

const (
	ChatMattermost ChatProvider = "mattermost"
	ChatTelegram   ChatProvider = "telegram"
)

type ChatAuthorDisplay string

const (
	ChatAuthorAutomatic ChatAuthorDisplay = "automatic"
	ChatAuthorLine      ChatAuthorDisplay = "line"
	ChatAuthorBot       ChatAuthorDisplay = "bot_only"
)

var ErrInvalidChatPresentation = errors.New("invalid chat presentation settings")

type ChatPresentation struct {
	ThinkingDetails bool              `json:"thinking_details"`
	AuthorDisplay   ChatAuthorDisplay `json:"author_display"`
}

type ChatPresentationPatch struct {
	ThinkingDetails *bool             `json:"thinking_details,omitempty" bson:"thinking_details,omitempty"`
	AuthorDisplay   ChatAuthorDisplay `json:"author_display,omitempty" bson:"author_display,omitempty"`
}

func (p ChatPresentationPatch) ValidFor(provider ChatProvider) bool {
	if provider != ChatTelegram && provider != ChatMattermost {
		return false
	}
	if p.ThinkingDetails != nil && provider != ChatTelegram {
		return false
	}
	switch p.AuthorDisplay {
	case "":
		return p.ThinkingDetails != nil
	case ChatAuthorAutomatic:
		return provider == ChatMattermost
	default:
		return p.AuthorDisplay == ChatAuthorLine || p.AuthorDisplay == ChatAuthorBot
	}
}

func (p ChatPresentationPatch) Effective(provider ChatProvider) ChatPresentation {
	mode := p.AuthorDisplay
	if mode == "" {
		mode = ChatAuthorLine
		if provider == ChatMattermost {
			mode = ChatAuthorAutomatic
		}
	}
	return ChatPresentation{
		ThinkingDetails: p.ThinkingDetails == nil || *p.ThinkingDetails,
		AuthorDisplay:   mode,
	}
}

type ChatPresentationStore interface {
	LoadChatPresentation(context.Context, string, ChatProvider) (ChatPresentation, error)
	SaveChatPresentation(context.Context, string, ChatProvider, ChatPresentationPatch) (ChatPresentation, error)
}
