import { spawnSync } from 'node:child_process';
import * as fs from 'node:fs';
import * as path from 'node:path';

const launchTimeout = 1_000;
const loadErrors = new Set(['ENOENT', 'EACCES', 'ENOEXEC']);

function miseCommandStarts(command) {
  const result = spawnSync(command, ['--version'], {
    stdio: 'ignore', timeout: launchTimeout, killSignal: 'SIGKILL',
  });
  if (result.error?.code === 'ETIMEDOUT') return true;
  if (loadErrors.has(result.error?.code)) return false;
  if (result.error) {
    const error = new Error('could not observe tool startup');
    error.retryable = true;
    throw error;
  }
  return !result.signal && result.status !== 126 && result.status !== 127;
}

export function verifyMiseLaunch(id, bins, installation, activePath) {
  const directories = activePath.split(':').map(directory => path.normalize(directory))
    .filter(directory => directory === installation || directory.startsWith(installation + '/'));
  let found = false;
  for (const name of new Set(bins.length > 0 ? bins : [id])) {
    if (!name || name === '.' || name === '..' || path.basename(name) !== name) continue;
    const command = directories.map(directory => path.join(directory, name))
      .find(filename => fs.lstatSync(filename, { throwIfNoEntry: false }));
    if (!command) continue;
    found = true;
    if (!miseCommandStarts(command)) throw new Error('installed command did not start');
  }
  if (!found) {
    const error = new Error('no declared command to verify');
    error.reason = 'no_declared_command';
    throw error;
  }
}
