import { useEffect, useState } from "react";
import type { AgentKind } from "./agents";
import { api, type AgentCatalog } from "./api";

/** Reads the V1 agent catalog once per mount; an unreadable catalog is empty. */
export function useAgentCatalog(): AgentCatalog {
  const [catalog, setCatalog] = useState<AgentCatalog>({});
  useEffect(() => {
    const controller = new AbortController();
    api.agents(controller.signal).then(
      (response) => { if (!controller.signal.aborted) setCatalog(response?.agents ?? {}); },
      () => undefined,
    );
    return () => controller.abort();
  }, []);
  return catalog;
}

/**
 * V1 owns model and effort names. A value the catalog does not list (a model
 * retired after the session started, or no catalog yet) is shown as is.
 */
export function selectionLabels(catalog: AgentCatalog, selection?: { kind: AgentKind; model: string; effort: string }) {
  const agent = selection ? catalog[selection.kind] : undefined;
  return {
    model: agent?.models?.find((model) => model.id === selection?.model)?.label ?? selection?.model ?? "",
    effort: agent?.efforts?.find((effort) => effort.id === selection?.effort)?.label ?? selection?.effort ?? "",
  };
}
