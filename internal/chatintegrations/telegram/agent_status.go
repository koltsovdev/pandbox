package telegram

import (
	"context"

	"github.com/koltsovdev/pandbox/internal/anchorplacement"
	"github.com/koltsovdev/pandbox/internal/chatintegrations"
	"github.com/koltsovdev/pandbox/internal/chatintegrations/delivery"
	"github.com/koltsovdev/pandbox/internal/conversation"
)

type agentNoticeKey struct {
	state  string
	reason string
	since  string
}

type agentNotice struct {
	key        agentNoticeKey
	generation int
}

const waitingNoticeState = "waiting"

// Routine telemetry must not split a Thinking run or replace its anchor.
func (s *outputSink) sendAgentStatus(ctx context.Context, current conversation.Conversation, event conversation.Event) delivery.Result {
	role := event.Role
	if !role.Valid() || (role == conversation.Peer && !current.Paired()) {
		return delivery.Result{Outcome: delivery.Ignored}
	}
	history := s.activity()
	previous := history.status[role]
	turn, _ := history.placement.OpenTurn(role)
	if event.Generation > 0 && event.Generation < max(previous.generation, turn.Generation) {
		return delivery.Result{Outcome: delivery.Ignored}
	}
	name := chatintegrations.AgentDisplayName(current.View(role).Spec)
	key, text := statusNotice(event, name, previous.key)
	if key.state == "" {
		return delivery.Result{Outcome: delivery.Ignored}
	}
	next := agentNotice{key: key, generation: max(event.Generation, previous.generation)}
	if next.key == previous.key {
		history.status[role] = next
		return delivery.Result{Outcome: delivery.Ignored}
	}

	activity := event.AnchorEvent()
	result := delivery.Result{Outcome: delivery.Ignored}
	if text != "" {
		result = s.sendFeedNotice(ctx, current, event, text, nil)
		if result.Outcome != delivery.Delivered {
			return result
		}
	}
	if history.status == nil {
		history.status = make(map[conversation.Role]agentNotice, 2)
	}
	history.status[role] = next
	if activity.Kind == anchorplacement.RoleReset {
		history.placement.ApplyBoundary(activity)
	} else if text != "" {
		history.placement.Observe(activity)
	}
	if key.state == waitingNoticeState || key.state == string(conversation.AgentStarting) {
		history.placement.ClearAnchor(role)
	}
	return result
}

func statusNotice(event conversation.Event, name string, previous agentNoticeKey) (agentNoticeKey, string) {
	state, reason := eventString(event, "state"), eventString(event, "reason")
	if isRoutineAgentStatus(event) {
		return agentNoticeKey{}, ""
	}
	if waiting, present := event.Data["waiting"]; present {
		if wait := chatintegrations.EventDocument(waiting); wait != nil {
			cause, _ := wait["cause"].(string)
			since, _ := wait["since"].(string)
			if cause != "" {
				return agentNoticeKey{state: waitingNoticeState, reason: cause, since: since}, chatintegrations.AgentWaitingNotice(name, cause)
			}
			return agentNoticeKey{}, ""
		}
		switch state {
		case "", string(conversation.AgentPending), string(conversation.AgentStarting), string(conversation.AgentRestarting):
			if previous.state == waitingNoticeState {
				return agentNoticeKey{state: string(conversation.AgentStarting)}, name + " is starting."
			}
			return agentNoticeKey{}, ""
		}
	}
	key := agentNoticeKey{state: state}
	switch state {
	case string(conversation.AgentRestarting):
		key.reason = reason
		if key.reason == "" {
			key.reason = "process_exited"
		}
		return key, chatintegrations.AgentRestartNotice(name, reason)
	case string(conversation.AgentUnavailable):
		key.reason = reason
		return key, chatintegrations.AgentUnavailableNotice(name, reason, event.Role, "your next message sent with /peer tries to start it again.")
	case string(conversation.AgentReady), string(conversation.AgentWorking), string(conversation.AgentIdle), string(conversation.AgentStopped), "exited":
		return key, ""
	default:
		return agentNoticeKey{}, ""
	}
}

func isRoutineAgentStatus(event conversation.Event) bool {
	return event.Type == conversation.EventAgentStatus &&
		(eventString(event, "reason") == "agent_error" || eventString(event, "reason") == "unanswered_request")
}
