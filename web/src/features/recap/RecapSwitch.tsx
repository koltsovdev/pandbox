import { useRef, useState } from "react";
import { APIError, api, type Session, type TerminalResource } from "../../api";
import { isAuthInterruption, resourceError } from "../auth/authOutcome";
import { Switch } from "../../ui/Switch";
import { Button } from "../../ui/Button";
import "./recap.css";

type RecapTarget =
  | { kind: "session"; resource: Session; onSaved: (value: Session) => void }
  | { kind: "terminal"; resource: TerminalResource; onSaved: (value: TerminalResource) => void };

export function useRecapSetting(target?: RecapTarget) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const request = useRef(false);
  const enabled = target?.resource.recap_enabled !== false;
  const change = async (next: boolean) => {
    if (!target || request.current) return;
    request.current = true;
    setBusy(true);
    setError("");
    const { id, recap_setting_revision = 0 } = target.resource;
    try {
      if (target.kind === "session") {
        const { session } = await api.updateSessionRecap(id, recap_setting_revision, next);
        target.onSaved(session);
      } else {
        const { terminal } = await api.updateTerminalRecap(id, recap_setting_revision, next);
        target.onSaved(terminal);
      }
    } catch (reason) {
      if (reason instanceof APIError && reason.code === "revision_conflict") {
        const confirmed = reason.body as { session?: Session; terminal?: TerminalResource } | undefined;
        if (target.kind === "session" && confirmed?.session?.id === id) target.onSaved(confirmed.session);
        if (target.kind === "terminal" && confirmed?.terminal?.id === id) target.onSaved(confirmed.terminal);
      }
      if (!isAuthInterruption(reason)) setError(resourceError(reason, "Could not save the summary setting."));
    } finally {
      request.current = false;
      setBusy(false);
    }
  };

  return { enabled, busy, error, change };
}

type RecapSetting = ReturnType<typeof useRecapSetting>;

export function RecapAction({ setting, label }: { setting: RecapSetting; label?: string }) {
  const { enabled, busy, change } = setting;
  return <Button appearance="editor" variant="link" disabled={busy} onClick={() => void change(!enabled)}>
    {label ?? (enabled ? "Disable recap" : "Enable recap")}
  </Button>;
}

export function RecapSwitch(target: RecapTarget) {
  const setting = useRecapSetting(target);
  const label = target.kind === "session" ? "Summary for this session" : "Summary for this tab";
  return <div className="recap-control">
    <label className="recap-toggle">
      <Switch checked={setting.enabled} disabled={setting.busy} onChange={event => void setting.change(event.currentTarget.checked)} />
      <span>{label}</span>
    </label>
    {setting.error ? <small role="alert">{setting.error}</small> : null}
  </div>;
}
