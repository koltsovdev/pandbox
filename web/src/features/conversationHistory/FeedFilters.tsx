import { useMemo } from "react";
import { AGENTS, isAgentKind } from "../../agents";
import { Checkbox } from "../../ui/Checkbox";
import { OptionsPopover } from "../../ui/OptionsPopover";
import { useOwnerView } from "../account/OwnerViewProvider";
import { historySourceOrder, historySources, pairHistorySources, type HistorySource } from "./rows";
import type { ConversationParticipant } from "./types";

export function useFeedFilters(participants?: ConversationParticipant[]) {
  const { view, setFeedSourceHidden } = useOwnerView();
  const solo = participants !== undefined && !participants.some(participant => participant.role === "peer");
  const hidden = useMemo(() => new Set(view.hidden_feed_sources.filter(source =>
    !solo || !pairHistorySources.has(source))), [solo, view.hidden_feed_sources]);
  return { hidden, onChange: (source: HistorySource, visible: boolean) => setFeedSourceHidden(source, !visible) };
}

export function FeedFilters({ hidden, onChange, participants }: {
  hidden: Set<HistorySource>; onChange: (source: HistorySource, visible: boolean) => void;
  participants?: ConversationParticipant[];
}) {
  const { error } = useOwnerView();
  const agents = new Map((participants ?? []).flatMap(({ role, agent }) =>
    isAgentKind(agent.kind) ? [[role, AGENTS[agent.kind].label] as const] : []));
  const pair = participants?.some(participant => participant.role === "peer");
  const sources = historySourceOrder.filter(source => pair || !pairHistorySources.has(source));
  const categories = sources.map(source => {
    const role = source === "primary" || source === "peer";
    const name = role ? agents.get(source) : undefined;
    const label = name ? pair ? `${historySources[source]} · ${name}` : name : historySources[source];
    return { source, label };
  });
  return <OptionsPopover label="Feed filters" className="history-filters" panelClassName="history-filter-options"
    trigger={{ appearance: "icon", variant: "secondary", "aria-label": "Filter feed", title: "Filter feed", children:
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8"
        strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
        <path d="M4 6h16M7 12h10m-7 6h4" />
      </svg>,
      "data-filtered": hidden.size > 0,
    }}>
    {categories.map(({ source, label }) => <Checkbox key={source} label={label} checked={!hidden.has(source)}
      onChange={event => onChange(source, event.currentTarget.checked)} />)}
    {error && <p role="alert">{error}</p>}
  </OptionsPopover>;
}
