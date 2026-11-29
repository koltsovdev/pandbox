import { AGENTS, launchLabel, AGENT_KINDS, isAgentKind } from "./agents";
import type { Session } from './api';
import type { RenameController } from './ui/InlineTitleEditor';

function launchTitle(preset: string, repository?: string) {
  const base = launchLabel(preset);
  const repositoryName = repository?.split('/').filter(Boolean).at(-1)?.trim();
  return repositoryName ? `${base} @ ${repositoryName}` : base;
}

export function initialTabTitle(preset: string, repository?: string) {
  return [...launchTitle(preset, repository)].slice(0, 80).join('');
}

export function apiSessionTitle(sandbox: Session) {
  const title = sandbox.title?.trim();
  if (title) return title;
  const repository = sandbox.repository_path;
  const task = sandbox.task_description?.trim();
  if (task) return task;
  const kind = sandbox.agent_selection?.kind ?? AGENT_KINDS.find(kind => sandbox.tools?.some(tool => tool.name === kind));
  return isAgentKind(kind) && (AGENTS[kind].titleWithoutRepository && sandbox.agent_selection?.kind === kind || repository?.trim()) ? launchTitle(kind, repository) : 'API session';
}

export function canRenameAPISession(sandbox: Session) {
  return sandbox.launch_mode === "headless" && !sandbox.deletion_phase &&
    ["provisioning", "ready", "running", "failed", "incompatible"].includes(sandbox.status);
}

// One API session's rename on one surface: the controller that may start it,
// and the same controller while it edits this session there.
export function apiSessionRename(sandbox: Session, rename: RenameController | undefined,
  surface: Parameters<RenameController["begin"]>[1]) {
  const renamer = rename && canRenameAPISession(sandbox) ? rename : undefined;
  const editing = renamer?.state?.id === sandbox.id && renamer.state.surface === surface;
  return { renamer, editor: editing ? renamer : undefined };
}
