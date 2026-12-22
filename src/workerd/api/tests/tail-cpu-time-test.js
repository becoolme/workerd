// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
//
// Tests that a batched tail worker (`tail(events)`) receives the invocation's measured CPU time
// on `event.cpuTime`: positive for a real invocation, sub-millisecond precise, and larger for an
// invocation that burned more CPU. The worker is deliberately configured WITHOUT a `limits`
// group — CPU measurement must not depend on a configured CPU budget. Before the OF fork wired
// the measurement into the trace outcome, every event reported exactly 0.
import * as assert from 'node:assert';

// Captured by the tail handler so the `test` block can assert on it after the fetch invocations
// complete. One entry per invocation, in delivery order.
let capturedEvents = [];

function burn(iterations) {
  let x = 0;
  for (let i = 0; i < iterations; i++) {
    x = (x + i) % 7;
  }
  return x;
}

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/burn') {
      // ~10ms+ of CPU on any hardware this test runs on, deterministic under a frozen test
      // clock because the loop is real work rather than a timer.
      return new Response('burned ' + burn(1e7));
    }
    // /trivial: as close to no work as a fetch handler can do.
    return new Response('ok');
  },

  tail(events) {
    capturedEvents.push(...events);
  },
};

export const test = {
  async test(ctrl, env) {
    // Trivial first, then the burn: delivery order matches invocation order.
    const trivial = await env.SERVICE.fetch('http://example.com/trivial');
    assert.strictEqual(await trivial.text(), 'ok');
    const burned = await env.SERVICE.fetch('http://example.com/burn');
    assert.ok((await burned.text()).startsWith('burned'));

    // The tail handler runs after each fetch invocation completes.
    await scheduler.wait(100);

    assert.strictEqual(
      capturedEvents.length,
      2,
      `expected 2 tail events, got ${capturedEvents.length}`
    );
    const [trivialEvent, burnEvent] = capturedEvents;

    for (const event of capturedEvents) {
      assert.strictEqual(
        typeof event.cpuTime,
        'number',
        `cpuTime should be a number, got ${typeof event.cpuTime}`
      );
    }

    // A near-empty invocation still measures real CPU: entering JavaScript, running the
    // handler and draining its microtasks takes microseconds, and the outcome keeps
    // sub-millisecond precision. Whole-millisecond truncation would report exactly 0 here.
    assert.ok(
      trivialEvent.cpuTime > 0,
      `trivial invocation should measure positive CPU, got ${trivialEvent.cpuTime}`
    );
    assert.ok(
      trivialEvent.cpuTime < 5,
      `trivial invocation should measure well under the burn, got ${trivialEvent.cpuTime}`
    );

    // The burn loop is orders of magnitude more work than the trivial handler.
    assert.ok(
      burnEvent.cpuTime > 1,
      `burn invocation should measure more than a millisecond, got ${burnEvent.cpuTime}`
    );
    assert.ok(
      burnEvent.cpuTime > trivialEvent.cpuTime,
      `burn (${burnEvent.cpuTime}) should exceed trivial (${trivialEvent.cpuTime})`
    );
  },
};
