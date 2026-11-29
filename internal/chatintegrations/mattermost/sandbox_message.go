package mattermost

import (
	"context"

	"github.com/koltsovdev/pandbox/internal/chatintegrations"
	"github.com/koltsovdev/pandbox/internal/conversation"
)

func (s *eventSender) postSandboxMessage(ctx context.Context, event conversation.Event) eventResult {
	line := chatintegrations.SandboxMessageHeader(event)
	if line == "" {
		return nil
	}
	// Its continuations use its own thread. The neutral root has no agent
	// identity, anchor or reply route.
	return s.postAnswer(ctx, answerIdentity{}, line+": "+eventText(event, "text"), &answerThread{})
}
