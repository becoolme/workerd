// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
//
// `workerd serve --do-standby`: a server starts while another process owns the Durable Object
// databases, and takes them over once told that it is gone.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readdir, readlink, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { env, platform } from 'node:process';
import { createInterface } from 'node:readline';
import { afterEach, beforeEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

const TIMEOUT_MS = 30_000;
let directory;
let servers;

class Server {
  #events = [];
  #waiting = [];

  constructor(args = []) {
    this.child = spawn(
      env.WORKERD_BINARY,
      [
        'serve',
        env.WORKERD_CONFIG,
        `--directory-path=do-disk=${directory}`,
        '--control-fd=3',
        ...args,
      ],
      { stdio: ['ignore', 'inherit', 'inherit', 'pipe'] }
    );
    this.control = this.child.stdio[3];
    // Writing to a server that has exited.
    this.control.on('error', () => {});
    this.exited = new Promise((resolve) => {
      this.child.once('exit', (code, signal) => resolve({ code, signal }));
    });
    createInterface({ input: this.control }).on('line', (line) => {
      this.#events.push(JSON.parse(line));
      for (const check of this.#waiting) check();
    });
    servers.push(this);
  }

  async event(name) {
    const found = new Promise((resolve) => {
      const check = () => {
        const event = this.#events.find((event) => event.event === name);
        if (event) resolve(event);
      };
      this.#waiting.push(check);
      check();
    });
    const exited = this.exited.then((end) => {
      throw new Error(`exited before "${name}": ${JSON.stringify(end)}`);
    });
    return await Promise.race([found, exited]);
  }

  async get(path) {
    const { port } = await this.event('listen');
    return await fetch(`http://127.0.0.1:${port}${path}`, {
      headers: { connection: 'close' },
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  }

  async getJson(path) {
    const response = await this.get(path);
    assert.equal(response.status, 200);
    return await response.json();
  }

  async kill(signal) {
    this.child.kill(signal);
    return await this.exited;
  }

  async activate() {
    this.control.write('{"event":"activate"}\n');
    await this.event('activated');
  }

  // The databases the process has open; only Linux says.
  async openDatabases() {
    if (platform !== 'linux') return [];
    const fds = `/proc/${this.child.pid}/fd`;
    const links = await Promise.all(
      (await readdir(fds)).map((fd) => readlink(join(fds, fd)).catch(() => ''))
    );
    return links.filter((link) => link.includes('.sqlite'));
  }
}

// Whether `promise` is still pending after `ms`.
async function pendingAfter(promise, ms) {
  const pending = Symbol('pending');
  return (await Promise.race([promise, sleep(ms, pending)])) === pending;
}

beforeEach(async () => {
  servers = [];
  directory = await mkdtemp(join(env.TEST_TMPDIR ?? tmpdir(), 'do-standby-'));
});
afterEach(async () => {
  await Promise.all(servers.map((server) => server.kill('SIGKILL')));
  await rm(directory, { recursive: true, force: true });
});

test('takes the databases over once activated, not before', async () => {
  const old = new Server();
  for (let i = 1; i <= 3; i++) {
    assert.equal((await old.getJson('/hit')).hits, i);
  }

  const next = new Server(['--do-standby']);
  assert.equal(await (await next.get('/stateless')).text(), 'ok');
  const waiting = next.getJson('/hit');
  waiting.catch(() => {});
  assert.ok(await pendingAfter(waiting, 500));
  assert.deepEqual(await next.openDatabases(), []);
  // The old server goes on writing while the next one stands by.
  assert.equal((await old.getJson('/hit')).hits, 4);
  if (platform === 'linux') {
    assert.notDeepEqual(await old.openDatabases(), []);
  }

  await old.kill('SIGKILL');
  assert.ok(await pendingAfter(waiting, 200));
  assert.deepEqual(await next.openDatabases(), []);

  await next.activate();
  const { hits, integrity } = await waiting;
  assert.equal(hits, 5);
  assert.deepEqual(integrity, [{ quick_check: 'ok' }]);
  assert.equal((await next.getJson('/hit')).hits, 6);
});

test('an alarm that comes due during the standby fires once, after the activation', async () => {
  const old = new Server();
  await old.getJson('/alarm?name=due&ms=1500');
  await old.getJson('/alarm?name=later&ms=4000');
  const next = new Server(['--do-standby']);
  await next.event('listen');
  await old.kill('SIGKILL');
  await sleep(2000);

  const activatedAt = Date.now();
  await next.activate();
  await sleep(3500);
  for (const name of ['due', 'later']) {
    const { alarms } = await next.getJson(`/read?name=${name}`);
    assert.equal(alarms.length, 1, name);
    assert.ok(alarms[0] >= activatedAt, name);
  }
});

test('a takeover chain under SIGKILL keeps every acknowledged write', async () => {
  let current = new Server();
  let acknowledged = 0;
  for (let round = 0; round < 5; round++) {
    const next = new Server(['--do-standby']);
    await next.event('listen');
    // Killed with writes in flight.
    const writes = Array.from({ length: 20 }, () =>
      current.getJson('/hit').then(
        () => acknowledged++,
        () => {}
      )
    );
    await sleep(round * 3);
    await current.kill('SIGKILL');
    await Promise.all(writes);
    await next.activate();
    const { hits, integrity } = await next.getJson('/read');
    assert.ok(hits >= acknowledged, `${hits} < ${acknowledged}`);
    assert.deepEqual(integrity, [{ quick_check: 'ok' }]);
    current = next;
  }
});

test('a server killed in standby leaves the databases as they were', async () => {
  const old = new Server();
  await old.getJson('/hit');
  const next = new Server(['--do-standby']);
  next.getJson('/hit').catch(() => {});
  await next.event('listen');
  await sleep(200);
  await next.kill('SIGKILL');
  assert.equal((await old.getJson('/hit')).hits, 2);
});

test('ends, rather than activates, when the control channel closes or says anything else', async () => {
  const closed = new Server(['--do-standby']);
  await closed.event('listen');
  closed.control.end();
  const garbled = new Server(['--do-standby']);
  await garbled.event('listen');
  garbled.control.write('{"event":"listen"}\n');
  for (const server of [closed, garbled]) {
    const { code } = await server.exited;
    assert.ok(code > 0, `exit code ${code}`);
  }
  assert.deepEqual(await readdir(directory), []);
});

test('a server told to stop in standby fails the waiting requests and exits', async () => {
  const server = new Server(['--do-standby']);
  const waiting = server.get('/hit');
  waiting.catch(() => {});
  assert.ok(await pendingAfter(waiting, 300));
  const stopped = server.kill('SIGTERM');
  assert.ok((await waiting).status >= 500);
  assert.deepEqual(await stopped, { code: 0, signal: null });
  assert.deepEqual(await readdir(directory), []);
});
