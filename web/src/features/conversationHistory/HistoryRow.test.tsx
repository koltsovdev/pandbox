// @vitest-environment jsdom
import "@testing-library/jest-dom/vitest";
import { MantineProvider } from "@mantine/core";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { createRef } from "react";
import { afterEach, expect, it, vi } from "vitest";
import { HistoryRowContent, type Expansion } from "./HistoryRow";
import { filterFeed, projectFeed, type FeedPost } from "./projectFeed";
import type { HistoryEvent } from "./types";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const peer = { conversation_id: "pair", at: "2026-12-01T21:00:00Z", role: "peer", agent: "claude" } as const;
const message: HistoryEvent = {
  ...peer, seq: 1, type: "message", data: { from: "peer", to: "primary", text: "The checksum matches." },
  placement: { anchor_seq: 1, anchor_kind: "text", part: "text" },
};
const outcome: HistoryEvent = {
  ...peer, seq: 2, type: "agent.turn", data: { status: "completed", duration_ms: 1200 },
  placement: { anchor_seq: 1, anchor_kind: "text", part: "outcome" },
};

it("labels a completed peer bubble when its message is filtered out", async () => {
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: vi.fn(), removeEventListener: vi.fn() }));
  const posts = projectFeed([message, outcome]);
  const expansion: Expansion = { expandedSections: new Set(), setOpen: vi.fn(), setExpandedCard: vi.fn() };
  const viewport = createRef<HTMLDivElement>();
  const content = (row: FeedPost) => <MantineProvider env="test">
    <div ref={viewport}><HistoryRowContent row={row} sandbox="pair" active pair expansion={expansion}
      agents={new Map()} viewport={viewport} /></div>
  </MantineProvider>;
  const { rerender } = render(content(posts[0]));
  const activity = screen.getByRole("article", { name: "Claude Code activity" });
  expect(within(activity).getByText("The checksum matches.")).toBeVisible();
  expect(within(activity).queryByText("Done", { exact: true })).toBeNull();

  const [filtered] = filterFeed(posts, new Set(["peers"]));
  rerender(content(filtered));
  expect(within(activity).queryByText("The checksum matches.")).toBeNull();
  expect(within(activity).getByText("Done", { exact: true })).toBeVisible();
  const check = within(activity).getByRole("button", { name: "Turn done" });
  expect(check).toHaveTextContent("✓");
  fireEvent.focus(check);
  const tooltip = within(await screen.findByRole("tooltip"));
  expect(tooltip.getByText("Execution time")).toBeVisible();
  expect(tooltip.getByText("1.2s")).toBeVisible();
});
