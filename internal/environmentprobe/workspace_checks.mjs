import { execFile, spawn } from 'node:child_process';
import { lstatSync, readFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';

import { loadProcessProfile } from '/opt/pandbox/runtime/process-spec.mjs';
import { installedRecord, verifyWorkspace } from '/opt/pandbox/runtime/workspace-verify.mjs';

const run = promisify(execFile);
const toolTimeout = 8_000;
const input = JSON.parse(process.argv[1]);
process.env.GH_NO_UPDATE_NOTIFIER = '1';
process.env.GLAB_CHECK_UPDATE = 'false';
process.env.GIT_TERMINAL_PROMPT = '0';
const profile = await loadProcessProfile('/opt/pandbox/runtime/process-profile.json');
const checks = JSON.parse(readFileSync('/opt/pandbox/environment/checks.json', 'utf8'));

function privateFile(filename, ...pieces) {
  const file = lstatSync(filename);
  if (!file.isFile() || file.uid !== profile.uid || (file.mode & 0o777) !== 0o600) {
    throw new Error('expected a private sandbox-user file');
  }
  const text = readFileSync(filename, 'utf8');
  if (!pieces.every(piece => text.includes(piece))) throw new Error('fixture data is missing');
}

async function checkGitConfig() {
  privateFile(join(profile.home, '.netrc'),
    `machine ${input.GitHub}\nlogin x-access-token\npassword ${input.Token}\n`,
    `machine ${input.GitLab}\nlogin oauth2\npassword ${input.Token}\n`);
  const config = process.env.XDG_CONFIG_HOME;
  if (checks.some(check => check.id === 'installed:github-cli')) {
    privateFile(join(config, 'gh/hosts.yml'), input.GitHub, `oauth_token: "${input.Token}"`);
    const gh = await run('gh', ['config', 'get', 'git_protocol', '--host', input.GitHub], { timeout: toolTimeout });
    if (gh.stdout.trim() !== 'https') throw new Error('gh did not load the fixture configuration');
  }
  if (checks.some(check => check.id === 'installed:gitlab-cli')) {
    privateFile(join(config, 'glab-cli/config.yml'), input.GitLab, `token: "${input.Token}"`);
    const glab = await run('glab', ['config', 'get', 'git_protocol', '--host', input.GitLab], { timeout: toolTimeout });
    if (glab.stdout.trim() !== 'https') throw new Error('glab did not load the fixture configuration');
  }
}

async function checkCodex() {
  const file = join(process.env.CODEX_HOME, 'config.toml');
  privateFile(file);
  await new Promise((resolve, reject) => {
    const child = spawn('codex', ['app-server', '--listen', 'stdio://', '-c', 'check_for_update_on_startup=false'], {
      stdio: ['pipe', 'pipe', 'ignore'],
    });
    const lines = createInterface({ input: child.stdout });
    const timer = setTimeout(() => finish(new Error('Codex handshake timed out')), toolTimeout);
    function finish(error) {
      clearTimeout(timer);
      lines.close();
      child.kill('SIGKILL');
      if (error) reject(error);
      else resolve();
    }
    child.once('error', finish);
    child.stdin.once('error', finish);
    child.once('exit', () => finish(new Error('Codex closed before initialization')));
    lines.on('line', line => {
      let message;
      try { message = JSON.parse(line); } catch { return; }
      if (message.id !== 1) return;
      finish(message.result ? undefined : new Error('Codex rejected initialization'));
    });
    child.stdin.write(JSON.stringify({
      id: 1, method: 'initialize',
      params: { clientInfo: { name: 'pandbox-environment-probe', version: '1' } },
    }) + '\n');
  });
}

function checkService(service) {
  const connection = {
    mongo: ['MONGO_URL', 27017],
    postgres: ['DATABASE_URL', 5432],
    redis: ['REDIS_URL', 6379],
  }[service];
  const url = new URL(process.env[connection[0]]);
  return new Promise((resolve, reject) => {
    const socket = createConnection({ host: url.hostname, port: Number(url.port || connection[1]) });
    socket.setTimeout(toolTimeout);
    socket.once('connect', () => { socket.destroy(); resolve(); });
    socket.once('error', reject);
    socket.once('timeout', () => { socket.destroy(); reject(new Error('service connection timed out')); });
  });
}

let check = 'workspace-verifier';
try {
  const workspace = verifyWorkspace(profile, checks, () => {});
  const failed = workspace.checks.find(result => result.status !== 'verified');
  if (failed || workspace.checks.length !== checks.length) {
    console.log(JSON.stringify({ check: failed?.id ?? check, retryable: failed?.status === 'probe_error' }));
    process.exit(1);
  }
  check = 'git-config';
  await checkGitConfig();

  if (checks.some(value => value.id === 'installed:java' && value.backend === 'core:java')) {
    check = 'installed:java';
    await run('java', ['-version'], { timeout: toolTimeout });
  }
  const commands = input.MiseCommands ?? {};
  const generic = checks.filter(value => value.id.startsWith('installed:') && Object.hasOwn(commands, value.component));
  if (generic.length > 0) {
    const installations = JSON.parse(readFileSync('/opt/pandbox/environment/installed.json', 'utf8'));
    for (const tool of generic) {
      check = tool.id;
      const installation = installedRecord(tool, installations);
      verifyMiseLaunch(tool.component, commands[tool.component] ?? [], installation.path, profile.path);
    }
  }
  if (checks.some(value => value.id === 'installed:claude')) {
    check = 'claude-config';
    privateFile(join(profile.home, '.claude.json'));
    privateFile(join(profile.home, '.claude/settings.json'));
  }
  if (checks.some(value => value.id === 'installed:codex')) {
    check = 'codex-app-server';
    await checkCodex();
  }
  for (const service of input.Services) {
    check = 'service:' + service;
    await checkService(service);
  }
  console.log(JSON.stringify({ ok: true }));
} catch (error) {
  console.log(JSON.stringify({
    check, retryable: error?.retryable === true,
    reason: error?.reason === 'no_declared_command' ? error.reason : undefined,
  }));
  process.exitCode = 1;
}
