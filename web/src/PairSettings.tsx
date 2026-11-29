import { Button } from "./ui/Button";
import { NumberField } from "./ui/NumberField";
import { SettingsGroup } from "./ui/SettingsGroup";
import { SettingsRow } from "./ui/SettingsRow";
import { Switch } from "./ui/Switch";
import { useProtectedRead } from "./features/auth/useProtectedRead";
import { isAuthInterruption, resourceError } from "./features/auth/authOutcome";
import { useRef, useState } from "react";
import {
  api,
  type PairSettingKey,
  type PairSettings,
  type PairSettingsLimits,
} from "./api";

const fields: { key: PairSettingKey; label: string; hint: string }[] = [
  { key: "idle_seconds", label: "Idle timeout", hint: "Seconds before idle agents stop" },
  { key: "max_message_chars", label: "Maximum message length", hint: "Characters per agent message" },
  { key: "queue_limit", label: "Message queue limit", hint: "Messages held while an agent waits or resumes" },
  { key: "messages_per_minute", label: "Message rate", hint: "Messages per minute, per agent" },
];

type Draft = Record<PairSettingKey, string>;

const draftOf = (settings: PairSettings): Draft =>
  Object.fromEntries(
    fields.map(({ key }) => [key, String(settings[key])]),
  ) as Draft;

/** Owner limits for the experimental pair mode (two agents in one Sandbox). */
export function PairSettingsForm() {
  const [settings, setSettings] = useState<PairSettings | null>(null);
  const [limits, setLimits] = useState<PairSettingsLimits | null>(null);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [stopImmediately, setStopImmediately] = useState(false);
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);
  const [saved, setSaved] = useState(false);
  const dirty = useRef(false);
  const idleDelay = useRef("");
  const generation = useRef(0);
  useProtectedRead(() => {
    let active = true;
    const observed = generation.current;
    api
      .pairSettings()
      .then((result) => {
        if (!active || observed !== generation.current) return;
        setSettings(result.settings);
        setLimits(result.limits);
        if (!dirty.current) {
          setDraft(draftOf(result.settings));
          setStopImmediately(result.settings.idle_seconds === 0);
        }
      })
      .catch((reason) => {
        if (isAuthInterruption(reason)) return;
        if (active) setError("Pair mode settings are unavailable.");
      });
    return () => {
      active = false;
    };
  }, []);
  const minimum = (key: PairSettingKey) =>
    key === "idle_seconds" && !stopImmediately ? Math.max(1, limits?.[key].min ?? 1) : limits?.[key].min;
  const invalid = (key: PairSettingKey) => {
    if (!draft || !limits) return true;
    const value = Number(draft[key]);
    return (
      draft[key].trim() === "" ||
      !Number.isInteger(value) ||
      value < (minimum(key) ?? limits[key].min) ||
      value > limits[key].max
    );
  };
  const valid = draft !== null && fields.every(({ key }) => !invalid(key));
  const save = async () => {
    if (!settings || !draft || !valid || saving) return;
    generation.current++;
    setSaving(true);
    setSaved(false);
    setError("");
    try {
      const next = { ...settings };
      for (const { key } of fields) next[key] = Number(draft[key]);
      const result = await api.savePairSettings(settings.revision, next);
      setSettings(result.settings);
      setLimits(result.limits);
      setDraft(draftOf(result.settings));
      setStopImmediately(result.settings.idle_seconds === 0);
      dirty.current = false;
      setSaved(true);
    } catch (failure) {
      setError(resourceError(failure, "Could not save pair mode settings."));
      // Reload the server revision (keeping the draft) so a stale save can
      // be retried after a conflict.
      api
        .pairSettings()
        .then((result) => {
          setSettings(result.settings);
          setLimits(result.limits);
        })
        .catch(() => {});
    } finally {
      setSaving(false);
    }
  };
  const updateField = (key: PairSettingKey, value: string) => {
    dirty.current = true;
    setSaved(false);
    setDraft(previous => previous && { ...previous, [key]: value });
  };

  return (
    <section className="account-pair-settings" aria-labelledby="account-pair-title">
      <h3 id="account-pair-title">Pair mode settings</h3>
      <p className="account-pair-intro">Changes apply to running pairs within a minute.</p>
      <form noValidate onSubmit={event => { event.preventDefault(); void save(); }}>
        <SettingsGroup className="account-pair-limits">
          <SettingsRow labelFor="pair-stop-immediately" label="Stop idle agents immediately">
            <Switch
              id="pair-stop-immediately"
              checked={stopImmediately}
              disabled={!draft || saving}
              onChange={event => {
                const enabled = event.currentTarget.checked;
                if (enabled && draft && !invalid("idle_seconds")) idleDelay.current = draft.idle_seconds;
                updateField("idle_seconds", enabled ? "0" : idleDelay.current);
                setStopImmediately(enabled);
              }}
            />
          </SettingsRow>
          {fields.map(({ key, label, hint }) => {
            const id = `pair-${key}`;
            const disabled = key === "idle_seconds" && stopImmediately;
            const hasError = Boolean(draft && limits && !disabled && invalid(key));
            return (
              <SettingsRow
                key={key}
                label={label}
                labelFor={id}
                labelID={`${id}-label`}
                hint={hint}
                hintID={`${id}-hint`}
                detail={hasError && <span className="account-pair-range" id={`${id}-range`}>Enter a whole number from {minimum(key)} to {limits?.[key].max}.</span>}
              >
                <NumberField
                  id={id}
                  step={1}
                  min={minimum(key)}
                  max={limits?.[key].max}
                  value={draft?.[key] ?? ""}
                  disabled={!draft || saving || disabled}
                  required
                  aria-labelledby={`${id}-label`}
                  aria-describedby={hasError ? `${id}-hint ${id}-range` : `${id}-hint`}
                  aria-invalid={hasError}
                  onChange={event => updateField(key, event.currentTarget.value)}
                />
              </SettingsRow>
            );
          })}
        </SettingsGroup>
        <div className="account-pair-footer">
          <p className="account-feedback" role="status" data-saved={saved || undefined}>
            {saving ? "Saving…" : saved ? "Pair settings saved." : ""}
          </p>
          <Button appearance="compact" variant="secondary" type="submit" disabled={!settings || !valid || saving}>
            Save changes
          </Button>
        </div>
        {error && <p className="account-pair-error" role="alert">{error}</p>}
      </form>
    </section>
  );
}
