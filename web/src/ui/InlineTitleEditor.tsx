import { useCallback, useEffect, useLayoutEffect, useRef, useState, type KeyboardEvent } from "react";
import { PencilIcon } from "../WorkspaceIcons";
import "./InlineTitleEditor.css";

type RenameSurface = "sidebar" | "header";
type RenameTarget = { id: string; title: string };
type RenameState = {
  id: string;
  scope: string;
  surface: RenameSurface;
  draft: string;
  busy: boolean;
  error: string;
  operation: number;
};

export type RenameController = {
  state: RenameState | null;
  name: "Tab" | "Session";
  begin: (target: RenameTarget, surface: RenameSurface) => void;
  change: (value: string) => void;
  cancel: () => void;
  save: () => Promise<void>;
  busy: boolean;
};

export function useTitleRename<T>(
  name: RenameController["name"], request: (id: string, title: string) => Promise<T>,
  onChanged: (record: T) => void, scope = "default",
): RenameController {
  const [state, setState] = useState<RenameState | null>(null);
  const stateRef = useRef<RenameState | null>(null);
  const operation = useRef(0);
  useEffect(() => { stateRef.current = state; }, [state]);
  useEffect(() => {
    operation.current++;
    stateRef.current = null;
    setState(null);
  }, [scope]);
  const begin = useCallback((target: RenameTarget, surface: RenameSurface) => {
    if (stateRef.current?.busy) return;
    const next = { id: target.id, scope, surface, draft: target.title, busy: false, error: "", operation: ++operation.current };
    stateRef.current = next;
    setState(next);
  }, [scope]);
  const change = useCallback((draft: string) => setState((current) => {
    const next = current ? { ...current, draft, error: "" } : current;
    stateRef.current = next;
    return next;
  }), []);
  const cancel = useCallback(() => setState((current) => {
    const next = current?.busy ? current : null;
    stateRef.current = next;
    return next;
  }), []);
  const save = useCallback(async () => {
    const current = stateRef.current;
    if (!current || current.busy) return;
    const draft = current.draft.trim();
    if (!draft || [...draft].length > 80) {
      const invalid = { ...current, error: !draft ? `${name} name is required` : `${name} name must be 80 characters or fewer` };
      stateRef.current = invalid;
      setState(invalid);
      return;
    }
    const submitted = { ...current, draft, busy: true, error: "" };
    stateRef.current = submitted;
    setState(submitted);
    try {
      const result = await request(submitted.id, submitted.draft);
      if (stateRef.current?.operation !== submitted.operation || stateRef.current.scope !== submitted.scope) return;
      onChanged(result);
      setState((latest) => {
        const next = latest?.operation === submitted.operation ? null : latest;
        stateRef.current = next;
        return next;
      });
    } catch (reason) {
      const error = reason instanceof Error ? reason.message : "Rename failed";
      setState((latest) => {
        const next = latest?.operation === submitted.operation ? { ...submitted, busy: false, error } : latest;
        stateRef.current = next;
        return next;
      });
    }
  }, [name, request, onChanged]);
  return { name, state, begin, change, cancel, save, busy: Boolean(state?.busy) };
}

export function InlineTitleEditor({ controller, className }: { controller: RenameController; className: string }) {
  const input = useRef<HTMLInputElement>(null);
  useLayoutEffect(() => { input.current?.select(); }, []);
  const state = controller.state;
  if (!state) return null;
  const onKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    event.stopPropagation();
    if (event.key === "Enter") { event.preventDefault(); void controller.save(); }
    if (event.key === "Escape") { event.preventDefault(); controller.cancel(); }
  };
  return <div className={`${className}-editor`} data-editing={state.id}>
    <input ref={input} autoFocus dir="auto" className={`${className}-input`} aria-label={`${controller.name} name`} value={state.draft} disabled={state.busy} onChange={(event) => controller.change(event.target.value)} onKeyDown={onKeyDown} />
    <button type="button" className="inline-save" aria-label={`Save ${controller.name} name`} disabled={state.busy} onClick={() => void controller.save()}>✓</button>
    {state.error ? <small className="rename-error" role="alert">{state.error}</small> : null}
  </div>;
}

export function TitleRenameButton({ controller, target, surface }: {
  controller: RenameController; target: RenameTarget; surface: RenameSurface;
}) {
  return <button type="button" className={surface === "sidebar" ? "rename-button" : "header-icon-button"}
    aria-label={`Rename ${controller.name.toLowerCase()}`} title={`Rename ${controller.name}`} disabled={controller.busy}
    onClick={event => { event.stopPropagation(); controller.begin(target, surface); }}>
    <PencilIcon />
  </button>;
}
