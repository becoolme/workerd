// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

import { DurableObject } from 'cloudflare:workers';

export class Counter extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec(
      'CREATE TABLE IF NOT EXISTS hits (n INTEGER PRIMARY KEY); ' +
        'CREATE TABLE IF NOT EXISTS alarms (at INTEGER)'
    );
  }

  async fetch(request) {
    const { pathname, searchParams } = new URL(request.url);
    const { sql } = this.ctx.storage;
    if (pathname === '/hit') {
      sql.exec('INSERT INTO hits DEFAULT VALUES');
    } else if (pathname === '/alarm') {
      await this.ctx.storage.setAlarm(Date.now() + Number(searchParams.get('ms')));
    }
    return Response.json({
      hits: sql.exec('SELECT count(*) AS n FROM hits').one().n,
      alarms: sql.exec('SELECT at FROM alarms').toArray().map((row) => row.at),
      integrity: sql.exec('PRAGMA quick_check').toArray(),
    });
  }

  alarm() {
    this.ctx.storage.sql.exec('INSERT INTO alarms VALUES (?)', Date.now());
  }
}

export default {
  fetch(request, env) {
    const { pathname, searchParams } = new URL(request.url);
    if (pathname === '/stateless') return new Response('ok');
    const name = searchParams.get('name') ?? 'a';
    return env.COUNTER.get(env.COUNTER.idFromName(name)).fetch(request);
  },
};
