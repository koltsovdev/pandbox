// @vitest-environment jsdom
import "@testing-library/jest-dom/vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { api, type PairSettings, type PairSettingsLimits } from "./api";
import { PairSettingsForm } from "./PairSettings";

vi.mock("./api", () => ({ api: { pairSettings: vi.fn(), savePairSettings: vi.fn() } }));
const settings: PairSettings = { revision: 0, idle_seconds: 900, max_message_chars: 20000, queue_limit: 10, messages_per_minute: 10 };
const limits: PairSettingsLimits = {
  idle_seconds: { min: 0, max: 86400 }, max_message_chars: { min: 100, max: 24000 },
  queue_limit: { min: 1, max: 100 }, messages_per_minute: { min: 1, max: 120 },
};
beforeEach(() => { vi.resetAllMocks(); vi.mocked(api.pairSettings).mockResolvedValue({ settings, limits }); });
afterEach(cleanup);

it("shows the server defaults and saves an edited limit with the revision", async () => {
  render(<PairSettingsForm />);
  const rate = screen.getByLabelText("Message rate");
  await waitFor(() => expect(rate).toHaveValue(10));
  expect(screen.getByLabelText("Idle timeout")).toHaveValue(900);
  vi.mocked(api.savePairSettings).mockResolvedValue({ settings: { ...settings, revision: 1, messages_per_minute: 12 }, limits });
  fireEvent.change(rate, { target: { value: "12" } });
  fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
  await waitFor(() => expect(api.savePairSettings).toHaveBeenCalledWith(0, { ...settings, messages_per_minute: 12 }));
  await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("Pair settings saved"));
});

it("blocks out-of-range values and reports a stale save", async () => {
  render(<PairSettingsForm />);
  const chars = screen.getByLabelText("Maximum message length");
  await waitFor(() => expect(chars).toHaveValue(20000));
  for (const value of ["0", "99", "24001", "1.5", ""]) {
    fireEvent.change(chars, { target: { value } });
    expect(screen.getByRole("button", { name: "Save changes" })).toBeDisabled();
  }
  fireEvent.change(chars, { target: { value: "5000" } });
  vi.mocked(api.savePairSettings).mockRejectedValue(new Error("Pair settings changed; reload before saving"));
  vi.mocked(api.pairSettings).mockResolvedValue({ settings: { ...settings, revision: 4 }, limits });
  fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Pair settings changed");
  expect(chars).toHaveValue(5000);
  // After the conflict the form reloads the current revision and keeps the draft.
  await waitFor(() => expect(api.pairSettings).toHaveBeenCalledTimes(2));
  vi.mocked(api.savePairSettings).mockResolvedValue({ settings: { ...settings, revision: 5, max_message_chars: 5000 }, limits });
  fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
  await waitFor(() => expect(api.savePairSettings).toHaveBeenLastCalledWith(4, { ...settings, revision: 4, max_message_chars: 5000 }));
});

// The pair never pauses on a per-task message count, so there is
// no such limit to set and no promise to ask the user.
it("offers no per-task message limit", async () => {
  render(<PairSettingsForm />);
  await waitFor(() => expect(screen.getByLabelText("Idle timeout")).toHaveValue(900));
  expect(screen.queryByLabelText("Agent messages per user task")).not.toBeInTheDocument();
  expect(screen.getAllByRole("spinbutton")).toHaveLength(4);
  expect(screen.getByRole("region", { name: "Pair mode settings" })).not.toHaveTextContent(/asks you whether to continue/);
});

// The idle time is in seconds; 0 stops an agent as soon as it is
// idle, a day is the most.
it("saves zero for the immediate-stop switch and takes positive delays up to a day", async () => {
  render(<PairSettingsForm />);
  const idle = screen.getByLabelText("Idle timeout");
  await waitFor(() => expect(idle).toHaveValue(900));
  const save = () => screen.getByRole("button", { name: "Save changes" });
  fireEvent.change(idle, { target: { value: "86401" } });
  expect(save()).toBeDisabled();
  fireEvent.change(idle, { target: { value: "-1" } });
  expect(save()).toBeDisabled();
  vi.mocked(api.savePairSettings).mockResolvedValue({ settings: { ...settings, revision: 1, idle_seconds: 0 }, limits });
  fireEvent.change(idle, { target: { value: "0" } });
  expect(save()).toBeDisabled();
  fireEvent.change(idle, { target: { value: "42" } });
  const immediate = screen.getByRole("switch", { name: "Stop idle agents immediately" });
  fireEvent.click(immediate);
  expect(idle).toBeDisabled();
  expect(idle).toHaveValue(0);
  fireEvent.click(save());
  await waitFor(() => expect(api.savePairSettings).toHaveBeenCalledWith(0, { ...settings, idle_seconds: 0 }));
  await waitFor(() => expect(immediate).toBeEnabled());
  fireEvent.click(immediate);
  expect(idle).toBeEnabled();
  expect(idle).toHaveValue(42);
});
