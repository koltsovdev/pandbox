import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { verifyMiseLaunch } from './mise_launch.mjs';

function installation(t, commands = { ripgrep: ['rg'] }) {
  const root = mkdtempSync(join(tmpdir(), 'pandbox-mise-launch-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const bin = join(root, 'bin');
  mkdirSync(bin);
  return {
    write(name, source) {
      writeFileSync(join(bin, name), source, { mode: 0o700 });
    },
    verify(id) {
      verifyMiseLaunch(id, commands[id] ?? [], root, `/usr/bin:${bin}:/bin`);
    },
  };
}

test('a named command with a missing interpreter fails even when a helper starts', t => {
  const tool = installation(t);
  tool.write('jq', '#!/no-such-pandbox-fixture-interpreter\n');
  tool.write('helper', '#!/bin/sh\nexit 0\n');
  assert.throws(() => tool.verify('jq'), /installed command did not start/);
});

test('exit 1 after startup still verifies and stdin is closed', t => {
  const tool = installation(t);
  tool.write('jq', '#!/bin/sh\ntest "$1" = --version || exit 126\nif read line; then exit 127; fi\nexit 1\n');
  assert.doesNotThrow(() => tool.verify('jq'));
});

for (const status of [126, 127]) {
  test(`exit ${status} indicates a launch error`, t => {
    const tool = installation(t);
    tool.write('jq', `#!/bin/sh\nexit ${status}\n`);
    assert.throws(() => tool.verify('jq'), /installed command did not start/);
  });
}

test('a signal from the command fails while the probe timeout verifies', t => {
  const tool = installation(t);
  tool.write('crash', '#!/bin/sh\nkill -TERM "$$"\n');
  tool.write('slow', '#!/bin/sh\nexec sleep 10\n');
  assert.throws(() => tool.verify('crash'), /installed command did not start/);
  assert.doesNotThrow(() => tool.verify('slow'));
});

test('an alias uses a command from the selected installation', t => {
  const tool = installation(t);
  tool.write('rg', '#!/bin/sh\nexit 1\n');
  assert.doesNotThrow(() => tool.verify('ripgrep'));
  const other = installation(t);
  assert.throws(() => other.verify('sh'), /no declared command to verify/);
});

test('a helper cannot verify an alias whose command does not start', t => {
  const tool = installation(t);
  tool.write('helper', '#!/bin/sh\nexit 0\n');
  tool.write('rg', '#!/no-such-pandbox-fixture-interpreter\n');
  assert.throws(() => tool.verify('ripgrep'), /installed command did not start/);
});

test('every installed declared command must start, and a missing alternate is allowed', t => {
  const tool = installation(t, { ripgrep: ['rg', 'rg-alt', 'rg-missing'] });
  tool.write('rg', '#!/bin/sh\nexit 0\n');
  assert.doesNotThrow(() => tool.verify('ripgrep'));
  tool.write('rg-alt', '#!/no-such-pandbox-fixture-interpreter\n');
  assert.throws(() => tool.verify('ripgrep'), /installed command did not start/);
});

test('a declared command must be found, even when the tool ID names an executable', t => {
  const tool = installation(t);
  tool.write('ripgrep', '#!/bin/sh\nexit 0\n');
  assert.throws(() => tool.verify('ripgrep'), /no declared command to verify/);
});

test('with no declared commands only the tool ID may be used', t => {
  const tool = installation(t);
  tool.write('helper', '#!/bin/sh\nexit 0\n');
  assert.throws(() => tool.verify('jq'), /no declared command to verify/);
  tool.write('jq', '#!/bin/sh\nexit 0\n');
  assert.doesNotThrow(() => tool.verify('jq'));
});
