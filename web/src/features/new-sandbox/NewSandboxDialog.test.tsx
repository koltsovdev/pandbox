// @vitest-environment jsdom
import '@testing-library/jest-dom/vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { MantineProvider } from '@mantine/core'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { api } from '../../api'
import { loadDraft, saveAccepted, warningAcknowledged } from './preferences'
import { NewSandboxDialog } from './NewSandboxDialog'

const codexLeaseMS = 5_000;

async function renderUntouchedCodexDefault() {
  const integrations = {gitlab: false, codex_connection: {can_launch: true, state: 'connected' as const, generation: 'g', revision: 1, fresh_for_ms: codexLeaseMS, client_observed_at: performance.now()}};
  const props = {ownerID: 'owner', opened: true, integrations, onCancel: vi.fn(), onCreate: vi.fn(), onCodexAction: vi.fn()};
  const view = render(<MantineProvider><NewSandboxDialog {...props}/></MantineProvider>);
  await act(async () => { await vi.advanceTimersByTimeAsync(0); });
  expect(screen.getByRole('radio', {name: 'Codex'})).toBeChecked();
  expect(screen.getByRole('button', {name: 'Create sandbox'})).toBeEnabled();
  return {view, props};
}

function expectCodexSelectionBlocked(onCreate: ReturnType<typeof vi.fn>) {
  expect(screen.getByRole('radio', {name: 'Codex'})).toBeChecked();
  expect(screen.getByRole('radio', {name: 'Terminal'})).not.toBeChecked();
  const create = screen.getByRole('button', {name: 'Create sandbox'});
  expect(create).toBeDisabled();
  fireEvent.click(create);
  expect(onCreate).not.toHaveBeenCalled();
}

describe('NewSandboxDialog repository validity', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.stubGlobal('matchMedia', vi.fn().mockReturnValue({ matches: false, addEventListener: vi.fn(), removeEventListener: vi.fn() }))
    vi.spyOn(api,'recentRepositories').mockResolvedValue({repositories:[]});
  vi.spyOn(api, 'environmentProfiles').mockResolvedValue({ server_time: new Date().toISOString(), profiles: [{ id: 'default', name: 'Default', revision: 1, definition: { tools: [{ id: 'codex', selector: { kind: 'latest' } }, { id: 'gitlab-cli', selector: { kind: 'latest' } }], services: [] }, status: 'ready', desired: { environment_fingerprint: 'fixture', workspace_image: 'fixture', tools: [], services: [] }, ready: { environment_fingerprint: 'fixture', workspace_image: 'fixture', valid_until: new Date(Date.now() + 120_000).toISOString(), tools: [{ id: 'codex', version: '0.155.0' }, { id: 'gitlab-cli', version: '1.116.0' }], services: [] } }] })
  })
  afterEach(() => { cleanup(); localStorage.clear(); vi.useRealTimers(); vi.unstubAllGlobals(); vi.restoreAllMocks() })

  it('keeps an untouched Codex selection blocked while its connection is checking', async () => {
    const {view, props} = await renderUntouchedCodexDefault();
    const integrations = {gitlab: false, codex_connection: {can_launch: false, state: 'checking' as const}};
    view.rerender(<MantineProvider><NewSandboxDialog {...props} integrations={integrations}/></MantineProvider>);
    expectCodexSelectionBlocked(props.onCreate);
    expect(screen.getByText('Checking the Codex connection…')).toBeVisible();
    expect(screen.getByRole('button', {name: 'Continue sign-in'})).toBeVisible();
  });

  it('keeps an untouched Codex selection blocked when its lease expires without a new status', async () => {
    const {props} = await renderUntouchedCodexDefault();
    await act(async () => { await vi.advanceTimersByTimeAsync(codexLeaseMS + 1_000); });
    expectCodexSelectionBlocked(props.onCreate);
    expect(screen.getByText('The last Codex verification expired.')).toBeVisible();
    expect(screen.getByRole('button', {name: 'Check connection'})).toBeVisible();
  });

  it.each(['automatic', 'click', 'keyboard', 'draft'] as const)('handles delayed Codex status with %s launch selection', async (selection) => {
    if (selection === 'draft') saveAccepted('owner', {repository: '', launch: 'terminal', profile: {id: 'default', revision: 1}, agentFullAccess: false});
    const draft = loadDraft('owner');
    const props = {ownerID: 'owner', opened: true, onCancel: vi.fn(), onCreate: vi.fn()};
    const pending = {gitlab: false, codex_connection: {can_launch: false, state: 'checking' as const}};
    const view = render(<MantineProvider><NewSandboxDialog {...props} integrations={pending}/></MantineProvider>);
    await act(async () => { await vi.advanceTimersByTimeAsync(0); });
    expect(screen.getByRole('radio', {name: 'Terminal'})).toBeChecked();
    if (selection === 'click') fireEvent.click(screen.getByRole('radio', {name: 'Terminal'}));
    if (selection === 'keyboard') {
      fireEvent.keyDown(screen.getByRole('radio', {name: 'Terminal'}), {key: 'ArrowRight'});
      fireEvent.keyDown(screen.getByRole('radio', {name: 'Codex'}), {key: 'ArrowLeft'});
    }
    const connected = {gitlab: false, codex_connection: {can_launch: true, state: 'connected' as const, generation: 'g', revision: 1, fresh_for_ms: 120_000, client_observed_at: performance.now()}};
    view.rerender(<MantineProvider><NewSandboxDialog {...props} integrations={connected}/></MantineProvider>);
    expect(screen.getByRole('radio', {name: selection === 'automatic' ? 'Codex' : 'Terminal'})).toBeChecked();
    expect(loadDraft('owner')).toEqual(draft);
    fireEvent.click(screen.getByRole('button', {name: 'Create sandbox'}));
    expect(props.onCreate).toHaveBeenCalledWith({draft: {repository: '', launch: selection === 'automatic' ? 'codex' : 'terminal', profile: {id: 'default', revision: 1}, agentFullAccess: false}});
  });

  it.each([true, false])('restores Claude permissions and submits full access=%s', async (full) => {
    const response = await api.environmentProfiles();
    const profile = response.profiles[0];
    profile.definition.tools.push({id:'claude', selector:{kind:'latest'}});
    profile.ready!.tools.push({id:'claude', version:'2.1.310'});
    vi.mocked(api.environmentProfiles).mockResolvedValue(response);
    saveAccepted('owner', {repository:'', launch:'claude', profile:{id:'default',revision:1}, agentFullAccess:full});
    const onCreate = vi.fn();
    render(<MantineProvider><NewSandboxDialog ownerID="owner" opened integrations={{gitlab:false,codex_connection:{can_launch: false, state:'not_connected'},claude_connection:{can_launch: true, state:'configured',revision:1,published:true}}} onCancel={vi.fn()} onCreate={onCreate}/></MantineProvider>);
    await act(async()=>{await vi.advanceTimersByTimeAsync(0)});
    expect(screen.getByRole('radio',{name:full?'Full access':'Standard'})).toBeChecked();
    fireEvent.click(screen.getByRole('button',{name:'Create sandbox'}));
    if (full) {
      await act(async()=>{await vi.advanceTimersByTimeAsync(300)});
      expect(onCreate).not.toHaveBeenCalled();
      expect(screen.getByText('Enable Claude Code Full access?')).toBeInTheDocument();
      fireEvent.click(screen.getByRole('checkbox',{name:'Don’t show this warning again on this browser'}));
      fireEvent.click(screen.getByRole('button',{name:'Enable full access'}));
      expect(warningAcknowledged('owner',1,'claude')).toBe(true);
      expect(warningAcknowledged('owner',1,'codex')).toBe(false);
    }
    expect(onCreate).toHaveBeenCalledWith({draft:{repository:'',launch:'claude',profile:{id:'default',revision:1},agentFullAccess:full}});
  });

  it.each([true, false])('creates from the last verified release with candidate present=%s', async (hasCandidate) => {
    saveAccepted('owner', { repository: '', launch: 'terminal', profile: { id: 'default', revision: 1 }, agentFullAccess: false });
    const response = await api.environmentProfiles();
    const profile = response.profiles[0];
    profile.admission = { state: 'admitted', release_id: 'retained', metadata_fresh: false };
    profile.desired = hasCandidate ? { ...profile.ready!, environment_fingerprint: 'next-candidate' } : undefined;
    vi.mocked(api.environmentProfiles).mockResolvedValue(response);
    const onCreate = vi.fn();
    render(<MantineProvider><NewSandboxDialog ownerID="owner" opened integrations={{ gitlab: false, codex_connection: {can_launch: false,  state: 'not_connected' } }} catalog={[]} onCancel={vi.fn()} onCreate={onCreate} /></MantineProvider>);
    await vi.advanceTimersByTimeAsync(0);
    const create = screen.getByRole('button', { name: 'Create sandbox' });
    expect(create).toBeEnabled();
    fireEvent.click(create);
    expect(onCreate).toHaveBeenCalledOnce();
    expect(onCreate.mock.calls[0][0].draft.profile).toEqual({ id: 'default', revision: 1 });
  });

  it('lets a GitHub-only owner choose repositories and asks to reconnect the selected source', async () => {
    saveAccepted('owner', { repository: 'github:9', launch: 'terminal', profile: { id: 'default', revision: 1 }, agentFullAccess: false })
    vi.spyOn(api, 'repository').mockResolvedValue({ repository: { id: 'github:9', source: 'github', name: 'app', path_with_namespace: 'octo/app', default_branch: 'main' } })
    vi.spyOn(api, 'repositories').mockResolvedValue({ repositories: [], next_page: null })
    const props = { ownerID: 'owner', catalog: [], onCancel: vi.fn(), onCreate: vi.fn() }
    const githubOnly = { gitlab: false, github: true, codex_connection: { can_launch: false, state: 'not_connected' as const } }
    const view = render(<MantineProvider><NewSandboxDialog {...props} integrations={githubOnly} opened /></MantineProvider>)
    await vi.advanceTimersByTimeAsync(0)
    expect(screen.getByRole('combobox', { name: 'Search repositories' })).toBeEnabled()
    expect(screen.getByRole('combobox', { name: 'Search repositories' })).toHaveValue('octo/app')
    expect(screen.getByRole('button', { name: 'Create sandbox' })).toBeEnabled()
    // Only GitLab connected: the GitHub repository needs GitHub.
    view.rerender(<MantineProvider><NewSandboxDialog {...props} integrations={{ ...githubOnly, gitlab: true, github: false }} opened /></MantineProvider>)
    await vi.advanceTimersByTimeAsync(0)
    expect(screen.getByText('Reconnect GitHub, or clear the repository.')).toBeInTheDocument()
  })

  it('keeps Create enabled when a selected repository is restored during a fast reopen', async () => {
    saveAccepted('owner', { repository: '9', launch: 'terminal', profile: { id: 'default', revision: 1 }, agentFullAccess: false })
    vi.spyOn(api, 'repository').mockResolvedValue({ repository: { id: '9', source: 'gitlab', name: 'project', path_with_namespace: 'team/project', default_branch: 'main' } })
    vi.spyOn(api, 'repositories').mockResolvedValue({ repositories: [], next_page: null })
    const props = { ownerID: 'owner', integrations: { gitlab: true, codex_connection: {can_launch: false,  state: 'not_connected' as const } }, catalog: [], onCancel: vi.fn(), onCreate: vi.fn() }
    const view = render(<MantineProvider><NewSandboxDialog {...props} opened /></MantineProvider>)
    await vi.advanceTimersByTimeAsync(0)
    expect(screen.getByRole('button', { name: 'Create sandbox' })).toBeEnabled()

    view.rerender(<MantineProvider><NewSandboxDialog {...props} opened={false} /></MantineProvider>)
    view.rerender(<MantineProvider><NewSandboxDialog {...props} opened /></MantineProvider>)
    await vi.advanceTimersByTimeAsync(0)

    expect(screen.getByRole('combobox', { name: 'Search repositories' })).toHaveValue('team/project')
    expect(screen.getByRole('button', { name: 'Create sandbox' })).toBeEnabled()
  })

  it('submits the selected profile revision and its exact displayed versions', async () => {
    const onCreate = vi.fn()
    render(<MantineProvider><NewSandboxDialog
      ownerID="owner"
      opened
      integrations={{ gitlab: false, codex_connection: {can_launch: true,  state: "connected", generation: "g", revision: 1, fresh_for_ms: 120_000, client_observed_at: performance.now() } }}
      catalog={[{
        name: 'codex',
        latest_version: '0.155.0',
        latest_releases: [],
        previously_used: [],
        checked_at: new Date().toISOString(),
        cached: false,
      }]}
      onCancel={vi.fn()}
      onCreate={onCreate}
    /></MantineProvider>)

    await vi.advanceTimersByTimeAsync(0)

    fireEvent.click(screen.getByRole('radio', { name: 'Codex' }))
    fireEvent.click(screen.getByRole('button', { name: 'Create sandbox' }))

    expect(onCreate).toHaveBeenCalledOnce()
    expect(onCreate.mock.calls[0][0].draft.profile).toEqual({ id: 'default', revision: 1 })
    fireEvent.click(screen.getByRole('button', { name: 'Details' }))
    expect(screen.getByText(/Codex · Latest \(0.155.0\)/)).toBeInTheDocument()
  })

  it('expires a selected Latest profile without a new server response', async () => {
    const observedAt = Date.parse('2026-01-01T00:00:00Z')
    vi.setSystemTime(observedAt)
    const resolution = { environment_fingerprint: 'same', workspace_image: 'image', valid_until: '2026-01-01T00:00:01Z', tools: [{ id: 'go', version: '1.19.13' }], services: [] }
    vi.spyOn(api, 'environmentProfiles').mockReset()
      .mockResolvedValueOnce({ server_time: '2026-01-01T00:00:00Z', profiles: [{ id: 'default', name: 'Default', revision: 1, status: 'ready', definition: { tools: [{ id: 'go', selector: { kind: 'latest' } }], services: [] }, desired: resolution, ready: resolution }] })
      .mockImplementation(() => new Promise(() => {}))
    render(<MantineProvider><NewSandboxDialog ownerID="owner" opened integrations={{ gitlab: false, codex_connection: {can_launch: false,  state: 'not_connected' } }} onCancel={vi.fn()} onCreate={vi.fn()} /></MantineProvider>)
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(screen.getByRole('button', { name: 'Create sandbox' })).toBeEnabled()
    await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
    expect(screen.getByRole('button', { name: 'Create sandbox' })).toBeDisabled()
  })

  it('preserves a Codex draft and offers reconnect without submitting', () => {
  saveAccepted('owner', { repository: '', launch: 'codex', profile: { id: 'default', revision: 1 }, agentFullAccess: false })
  const onCreate = vi.fn()
  const onCodexAction = vi.fn()
  render(<MantineProvider><NewSandboxDialog ownerID="owner" opened integrations={{ gitlab: false, codex_connection: {can_launch: false,  state: 'reconnect_required', reason: 'migration_required' } }} catalog={[]} onCancel={vi.fn()} onCreate={onCreate} onCodexAction={onCodexAction} /></MantineProvider>)
  expect(screen.getByRole('radio', { name: /Codex/ })).toBeChecked()
  expect(screen.getByRole('button', { name: 'Create sandbox' })).toBeDisabled()
  fireEvent.click(screen.getByRole('button', { name: 'Reconnect Codex' }))
  expect(onCodexAction).toHaveBeenCalledWith('reconnect')
  expect(onCreate).not.toHaveBeenCalled()
  })
})
