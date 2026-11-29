import { useAPIConnectionList } from "../api-connections/useAPIConnectionList";
import { AGENTS, AGENT_KINDS, LAUNCH_KINDS, isAgentKind, launchLabel, canLaunchAgent } from "../../agents";
import { useAccess, useProtectedRead } from '../auth/useProtectedRead';
import { isAuthInterruption } from '../auth/authOutcome';
import {
  connectionConfirmation,
  diagnoseConnection,
} from "../../connectionDiagnostics";
import { useEffect, useId, useMemo, useRef, useState } from "react";
import { FocusTrap, Portal } from "@mantine/core";
import {api} from "../../api";
import type {
  IntegrationStatus,
  Repository,
  RepositorySource,
  ToolCatalog,
  EnvironmentProfile,
} from "../../api";
import { RepositoryPicker } from "./RepositoryPicker";
import { anySourceConnected, incompleteSourcesText, repositorySourceName, sourceConnected } from "./RepositorySource";
import { ProfileCards } from "./EnvironmentProfiles";
import {
  startEditor,
  type Editor,
} from "./ProfileEditor";
import { ProfileDialog } from "./ProfileDialog";
import { useEnvironmentProfiles } from "./useEnvironmentProfiles";
import { FullAccessConfirmation } from "./FullAccessConfirmation";
import {
  useCodexConnection,
  type CodexConnectionAction,
} from "../auth/codexConnection";
import {
  acknowledgeWarning,
  loadDraft,
  saveDraft,
  warningAcknowledged,
  type SandboxDraft,
} from "./preferences";
import "./design.css";
export type SandboxSubmission = { draft: SandboxDraft };

export function NewSandboxDialog({
  ownerID,
  opened,
  integrations,
  onCancel,
  onClosed,
  onCreate,
  onRepositoryResolved,
  onCodexAction,
}: {
  ownerID: string;
  opened: boolean;
  integrations: IntegrationStatus;
  catalog?: ToolCatalog[];
  onCancel: () => void;
  onClosed?: () => void;
  onCreate: (submission: SandboxSubmission) => void;
  onRepositoryResolved?: (repository: Repository) => void;
  onCodexAction?: (action: Exclude<CodexConnectionAction, null>) => void;
}) {
  const preparationStatusID = useId();
  const suspended = useAccess().phase !== 'ready';
  const initial = useRef(loadDraft(ownerID));
  const defaults = initial.current;
  const launchChosen = useRef(Boolean(defaults));
  const connection = useCodexConnection(integrations.codex_connection);
  const [recentRepositories,setRecentRepositories] = useState<Repository[]>([]);
  const [recentError,setRecentError] = useState(false);
  const [recentIncomplete,setRecentIncomplete] = useState<RepositorySource[]>([]);
  const [selectedRepository,setSelectedRepository] = useState<Repository>();
  useProtectedRead(()=>{
    if (!opened) return;
    const controller = new AbortController();
    const timer = window.setTimeout(()=>controller.abort(),20_000);
    setRecentError(false);
    void api.recentRepositories(controller.signal).then(result=>{if (!controller.signal.aborted) {setRecentRepositories(result.repositories);setRecentIncomplete(result.incomplete_sources ?? []);}}).catch(reason=>{if (!controller.signal.aborted && !isAuthInterruption(reason)) setRecentError(true);}).finally(()=>window.clearTimeout(timer));
    return ()=>{controller.abort();window.clearTimeout(timer);};
  },[opened,ownerID]);
  const [repositoryQuery, setRepositoryQuery] = useState("");
  const [repository, setRepository] = useState(defaults?.repository ?? "");
  const [validation, setValidation] = useState({
    id: defaults?.repository ?? "",
    valid: !defaults?.repository,
  });
  const [launch, setLaunch] = useState(
    defaults?.launch ?? (canLaunchAgent(integrations, AGENT_KINDS[0]) ? AGENT_KINDS[0] : "terminal"),
  );
  const [fullAccess, setFullAccess] = useState(
    defaults?.agentFullAccess ?? false,
  );
  const warningRevision = 1;
  const permissionProvider = isAgentKind(launch) ? launch : AGENT_KINDS[0];
  const [confirmed, setConfirmed] = useState(false),
    [confirming, setConfirming] = useState(false),
    [remember, setRemember] = useState(false),
    [submitAfterConfirm, setSubmitAfterConfirm] = useState(false);
  const [selected, setSelected] = useState<EnvironmentProfile | null>(null),
    [selectedID, setSelectedID] = useState(defaults?.profile?.id ?? "default");
  const [editor, setEditor] = useState<Editor | null>(null), [saving, setSaving] = useState(false);
  const profileOpener = useRef<HTMLButtonElement | null>(null);
  const title = useRef<HTMLHeadingElement>(null),
    scroll = useRef<HTMLDivElement>(null);
  const opener = useRef<HTMLElement | null>(null);
  const wasOpened = useRef(false);
  if (
    opened &&
    !wasOpened.current &&
    document.activeElement instanceof HTMLElement
  )
    opener.current = document.activeElement;
  wasOpened.current = opened;
  const closeCallback = useRef(onClosed);
  closeCallback.current = onClosed;
  const select = (profile: EnvironmentProfile | null) => {
    setSelected(profile);
    if (profile) {
      setSelectedID(profile.id);
      if (launch !== "terminal" && !profile.definition.tools.some((item) => item.id === launch)) {
        setLaunch("terminal");
        setFullAccess(false);
      }
    }
  };
  const connectionList = useAPIConnectionList(opened);
  const data = useEnvironmentProfiles(opened, selectedID, select);
  useEffect(() => {
    if (!opened) return;
    const draft = loadDraft(ownerID);
    launchChosen.current = Boolean(draft);
    const profileID = draft?.profile?.id ?? "default";
    // The published selection can still belong to a cancelled profile choice.
    // Validate the restored launch against the draft's current profile instead.
    const profile =
      data.profiles.find((item) => item.id === profileID) ??
      data.profiles.find((item) => item.id === "default");
    const restoredLaunch =
      profile && draft?.launch && draft.launch!=="terminal" && !profile.definition.tools.some((item) => item.id === draft.launch)
        ? "terminal"
        : (draft?.launch ?? (canLaunchAgent(integrations, AGENT_KINDS[0]) ? AGENT_KINDS[0] : "terminal"));
    setRepository(draft?.repository ?? "");
    setRepositoryQuery("");
    setSelectedID(profileID);
    setLaunch(restoredLaunch);
    setFullAccess(restoredLaunch !== "terminal" && (draft?.agentFullAccess ?? false));
    setConfirmed(false);
    setConfirming(false);
    setRemember(false);
    setSubmitAfterConfirm(false);
    setEditor(null);
  }, [opened, ownerID]);
  const defaultAgentAvailable = canLaunchAgent(integrations, AGENT_KINDS[0]);
  useEffect(() => {
    if (!opened || launchChosen.current) return;
    const agent = AGENT_KINDS[0];
    // Keep the selected agent on a connection lapse so creation stays blocked.
    if (defaultAgentAvailable && (!selected || selected.definition.tools.some(tool => tool.id === agent))) setLaunch(agent);
  }, [opened, ownerID, defaultAgentAvailable, selected]);
  useEffect(() => {
    if (opened) {
      if (!suspended && !confirming && !editor) title.current?.focus({ preventScroll: true });
      const old = document.body.style.overflow;
      document.body.style.overflow = "hidden";
      return () => {
        document.body.style.overflow = old;
      };
    }
    closeCallback.current?.();
    const focus = opener.current;
    if (
      window.innerWidth > 760 &&
      focus?.isConnected &&
      !focus.closest("[inert]")
    )
      focus.focus({ preventScroll: true });
  }, [opened, suspended]);
  const preference = useMemo<SandboxDraft>(
    () => ({
      repository,
      launch,
      profile: selected
        ? { id: selected.id, revision: selected.revision }
        : (defaults?.profile ?? { id: "default", revision: 1 }),
      agentFullAccess: launch !== "terminal" && fullAccess,
    }),
    [repository, launch, selected, fullAccess],
  );
  const repositoryValid =
    (!repositoryQuery.trim() && !repository) ||
    (Boolean(repository) && validation.id === repository && validation.valid);
  const invalid =
    !repositoryValid ||
    !selected ||
    selected.status !== "ready" ||
    !selected.ready ||
    (selected.admission
      ? selected.admission.state !== "admitted"
      : selected.ready.environment_fingerprint !== selected.desired?.environment_fingerprint) ||
    (isAgentKind(launch) && (!selected.ready.tools.some(item => item.id === launch) || !canLaunchAgent(integrations, launch)));

  const blockedReason = !repositoryValid
    ? "repository_invalid"
    : !selected
      ? "profile_missing"
      : selected.status !== "ready" || !selected.ready
        ? "profile_not_ready"
        : launch === "codex" && !connection.canLaunch
          ? "codex_unavailable"
          : invalid
            ? "form_invalid"
            : "none";
  useEffect(() => {
    diagnoseConnection("action_blocked", {
      ...connectionConfirmation(integrations.codex_connection),
      endpoint_category: "sandbox_creation",
      profile_id: selected?.id,
      state: connection.state,
      blocked_reason: blockedReason,
      outcome: invalid ? "disabled" : "enabled",
    });
  }, [
    invalid,
    blockedReason,
    connection.state,
    integrations.codex_connection,
    selected?.id,
  ]);
  const requestCreate = () => {
    diagnoseConnection("action_request", {
      ...connectionConfirmation(integrations.codex_connection),
      endpoint_category: "sandbox_creation",
      profile_id: selected?.id,
      outcome: invalid ? "blocked" : "clicked",
    });
    if (invalid) return;
    if (
      launch !== "terminal" &&
      fullAccess &&
      !confirmed &&
      !warningAcknowledged(ownerID, warningRevision, permissionProvider)
    ) {
      setSubmitAfterConfirm(true);
      setConfirming(true);
      return;
    }
    onCreate({ draft: preference });
  };
  const closeEditor = () => { setEditor(null); data.setError(""); };
  const restoreEditorFocus = () => {
    if (!opened || suspended || editor) return;
    const trigger = profileOpener.current;
    if (trigger?.isConnected && !trigger.hidden) trigger.focus({ preventScroll: true });
    else scroll.current?.querySelector<HTMLElement>(".design-profile-actions > button")?.focus({ preventScroll: true });
  };
  const openEditor = (opener: HTMLButtonElement, edit = false) => {
    profileOpener.current = opener;
    setEditor(startEditor(data.selected, edit));
  };
  const currentProfile = data.profiles.find(profile => profile.id === editor?.base?.id);
  // A selected repository needs its own source to be connected.
  const selectedSource = selectedRepository?.id === repository ? selectedRepository.source : undefined;
  const reason = !selected
    ? "Choose an environment."
    : repositoryQuery.trim() && !repository
          ? "Choose a repository from the results, or clear the search."
          : repository && !(selectedSource ? sourceConnected(integrations, selectedSource) : anySourceConnected(integrations))
            ? `Reconnect ${selectedSource ? repositorySourceName(selectedSource) : "GitLab or GitHub"}, or clear the repository.`
            : !repositoryValid
              ? "Choose an available repository or clear the selection."
              : launch === "codex" && !connection.canLaunch
                ? "Connect Codex, or open with Terminal."
                : "";
  return (
    <>
      {opened && (
        <Portal>
          <FocusTrap active={!suspended && !confirming && !editor}>
            <section
              className="sandbox-design"
              data-screen="new"
              role="dialog"
              aria-modal="true"
              aria-labelledby="design-title"
              tabIndex={-1}
              hidden={suspended}
              style={suspended ? { display: 'none' } : undefined}
              aria-hidden={suspended || !!editor || undefined}
              inert={suspended || confirming || !!editor || undefined}
              onKeyDown={(event) => {
                if (event.key === "Escape" && !confirming && !editor) {
                  event.preventDefault();
                  event.stopPropagation();
                  onCancel();
                }
              }}
            >
              <div className="design-scroll" ref={scroll}>
                <header className="design-header">
                  <button
                    type="button"
                    className="design-close"
                    aria-label="Close new sandbox"
                    disabled={saving}
                    onClick={onCancel}
                  >
                    ×
                  </button>
                  <h1
                    id="design-title"
                    className="new-sandbox-title"
                    tabIndex={-1}
                    data-autofocus
                    ref={title}
                  >
                    New sandbox
                  </h1>
                </header>
                <div className="design-content">
                  {!editor && data.error && (
                    <p className="design-hint" role="alert">
                      {data.error}
                    </p>
                  )}
                  <form
                    className="new-sandbox-form design-form"
                    onSubmit={(event) => {
                      event.preventDefault();
                      requestCreate();
                    }}
                  >
                    {recentError && <small role="status">Recent repositories unavailable. Search the repository catalog below.</small>}
                    {incompleteSourcesText(recentIncomplete).map(line => <small key={line} role="status">{line}</small>)}
                    <RepositoryPicker
                      variant="design"
                      value={repository}
                      recentIDs={[]}
                      recentRepositories={recentRepositories}
                      enabled={anySourceConnected(integrations)}
                      opened={opened}
                      onQueryChange={setRepositoryQuery}
                      onChange={setRepository}
                      onValidityChange={(valid) =>
                        setValidation({ id: repository, valid })
                      }
                      onSelectedRepositoryChange={(value) => {
                        setSelectedRepository(value);
                        if (value) onRepositoryResolved?.(value);
                      }}
                    />
                    <ProfileCards
                      profiles={data.profiles}
                      queue={data.queue}
                      statusID={preparationStatusID}
                      selected={data.selected}
                      onSelect={data.select}
                      onCreate={(event) => openEditor(event.currentTarget)}
                      onEdit={(event) => openEditor(event.currentTarget, true)}
                      onRetry={() => void data.retry()}
                    />
                    <section className="design-section design-launch-section">
                      <h2>Open with</h2>
 {isAgentKind(launch) && !canLaunchAgent(integrations, launch) ? <p>Connect {AGENTS[launch].label} in Settings → Integrations.</p> : null}
                      <div
                        className="design-segments"
                        role="radiogroup"
                        aria-label="Open with"
                      >
                        {LAUNCH_KINDS.map((value) => (
                          <button
                            type="button"
                            role="radio"
                            key={value}
                            aria-checked={launch === value}
                            tabIndex={launch === value ? 0 : -1}
                            disabled={
                              value !== "terminal" &&
                              Boolean(selected) &&
                              !selected!.definition.tools.some(
                                (item) => item.id === value,
                              )
                            }
                            onClick={() => {
                              launchChosen.current = true;
                              setLaunch(value);
                              if (value !== launch) {
                                setFullAccess(false);
                                setConfirmed(false);
                              }
                            }}
                            onKeyDown={(event) => {
                              if (
                                [
                                  "ArrowLeft",
                                  "ArrowRight",
                                  "ArrowUp",
                                  "ArrowDown",
                                ].includes(event.key)
                              ) {
                                event.preventDefault();
                                const enabled = LAUNCH_KINDS.filter(
                                  choice => choice === "terminal" || selected?.definition.tools.some(item => item.id === choice),
                                );
                                const direction = event.key === "ArrowLeft" || event.key === "ArrowUp" ? -1 : 1;
                                const next = enabled[(enabled.indexOf(value) + direction + enabled.length) % enabled.length];
                                if (
                                  next === "terminal" ||
                                  selected?.definition.tools.some(
                                    (item) => item.id === next,
                                  )
                                ) {
                                  launchChosen.current = true;
                                  if (next !== launch) { setFullAccess(false); setConfirmed(false); }
                                  setLaunch(next);
                                  const parent =
                                    event.currentTarget.parentElement;
                                  requestAnimationFrame(() =>
                                    parent
                                      ?.querySelector<HTMLElement>(
                                        '[aria-checked="true"]',
                                      )
                                      ?.focus(),
                                  );
                                }
                              }
                            }}
                          >
                            {launchLabel(value)}
                          </button>
                        ))}
                      </div>
                      <fieldset className="design-permissions" hidden={launch === "terminal"}>
                        <legend>Permissions</legend>
                        <div className="design-permission-options">
                          {([
                            [false, "Standard", "Ask for approval when needed"],
                            [true, "Full access", "Run commands and edit files without approval"],
                          ] as const).map(([full, label, description]) => (
                            <label className="design-permission-option" key={label}>
                              <input
                                type="radio"
                                name="sandbox-permissions"
                                aria-label={label}
                                checked={fullAccess === full}
                                onChange={() => {
                                  launchChosen.current = true;
                                  if (!full) {
                                    setFullAccess(false);
                                    setConfirmed(false);
                                  } else if (warningAcknowledged(ownerID, warningRevision, permissionProvider)) {
                                    setFullAccess(true);
                                  } else setConfirming(true);
                                }}
                              />
                              <span className="design-permission-check" aria-hidden="true"><svg viewBox="0 0 16 16" width="12" height="12" fill="none"><path d="m3 8 3 3 7-7" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" /></svg></span>
                              <span><strong>{label}</strong><small>{description}</small></span>
                            </label>
                          ))}
                        </div>
                      </fieldset>
                      <div
                        className="design-codex-guidance"
                        hidden={launch !== "codex" || connection.canLaunch}
                      >
                        {connection.state === "not_connected" ? (
                          <p>Connect Codex before starting a Codex tab.</p>
                        ) : (
                          <p>{connection.message}</p>
                        )}
                        {connection.action && onCodexAction && (
                          <button
                            type="button"
                            className="design-link"
                            onClick={() => {
                              saveDraft(ownerID, preference);
                              onCodexAction(connection.action!);
                            }}
                          >
                            {connection.action === "reconnect"
                              ? "Reconnect Codex"
                              : connection.action === "connect"
                                ? "Connect Codex"
                                : connection.action === "resume"
                                  ? "Continue sign-in"
                                  : "Check connection"}
                          </button>
                        )}
                      </div>
                    </section>
                    <footer className="design-footer new-sandbox-footer">
                      <p
                        className="design-hint"
                        role="status"
                        data-create-reason
                      >
                        {reason}
                      </p>
                      <button
                        type="submit"
                        className="design-primary"
                        disabled={invalid}
                        aria-describedby={selected && selected.status !== "ready" ? preparationStatusID : undefined}
                      >
                        Create sandbox
                      </button>
                    </footer>
                  </form>
                </div>
              </div>
            </section>
          </FocusTrap>
        </Portal>
      )}
      {opened && <ProfileDialog editor={editor} onChange={setEditor} onClose={closeEditor} onClosed={restoreEditorFocus}
        saving={saving} current={currentProfile} connectionList={connectionList} error={data.error}
        onReload={() => {
          if (currentProfile) setEditor(startEditor(currentProfile, true));
          data.setError("");
        }}
        onDeletingChange={setSaving}
        onDelete={async base => {
          await data.archive(base);
          const fallback = data.profiles.find(profile => profile.id === "default");
          if (fallback) saveDraft(ownerID, { ...preference, profile: { id: fallback.id, revision: fallback.revision }, launch: (preference.launch==="terminal" || fallback.definition.tools.some(tool => tool.id === preference.launch)) ? preference.launch : "terminal", agentFullAccess: fallback.definition.tools.some(tool => tool.id === preference.launch) && preference.agentFullAccess });
          closeEditor();
        }}
        onDiscardCandidate={base => {
          setSaving(true);
          void data.discardCandidate(base).then(closeEditor).catch(() => {}).finally(() => setSaving(false));
        }}
        onSave={() => {
          if (!editor) return;
          setSaving(true);
          void data.saveEditor(editor, connectionList, setEditor).then(profile => {
            data.select(profile);
            closeEditor();
          }).catch(() => {}).finally(() => setSaving(false));
        }} />}
      <FullAccessConfirmation
        provider={launchLabel(launch)}
        opened={confirming}
        remember={remember}
        onRemember={setRemember}
        onCancel={() => {
          setConfirming(false);
          setSubmitAfterConfirm(false);
          setFullAccess(false);
        }}
        onConfirm={() => {
          if (isAgentKind(launch) && !canLaunchAgent(integrations, launch)) {
            setSubmitAfterConfirm(false);
            return;
          }
          setConfirming(false);
          setFullAccess(true);
          setConfirmed(true);
          if (remember) acknowledgeWarning(ownerID, warningRevision, permissionProvider);
          if (submitAfterConfirm) {
            setSubmitAfterConfirm(false);
            if (!invalid)
              onCreate({ draft: { ...preference, agentFullAccess: true } });
          }
        }}
      />
    </>
  );
}
