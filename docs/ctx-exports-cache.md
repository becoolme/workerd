# Per-entrypoint cache for `ctx.exports`

Status: design. No runtime behavior is implemented by this document.

## Goal

Provide the platform's `exports.<name>.cache` equivalent: cache internal
`ctx.exports` fetch calls **per named entrypoint**, reusing the VRT host cache
(TTL, Vary, tags, SWR, shared upper tier, purge) that already backs the public
HTTP ingress. Default off. Unconfigured workers must keep today's behavior.

## Why the loopback path

`ctx.exports.<name>.fetch()` dispatches to another entrypoint of the **same**
worker inside workerd; it never traverses the host ingress. The host ingress is
the only cache today, so the hook has to sit on the workerd internal dispatch,
not in front of it.

## Where the hook goes

- `src/workerd/server/factory/worker-factory.c++` creates the `ctxExports`
  object, but it is **filled** by `worker_set_ctx_exports`: it compiles the
  Rust-provided `spec.globals` (including each `LOOPBACK_SERVICE_STUB`
  binding) into the object. Each loopback stub is a numbered subrequest
  channel; the channel is resolved by the Rust server's
  `resolve_entrypoint`.
- Therefore the decorator belongs where the **channel/global is built**
  (Rust `resolve_entrypoint` / the globals construction), not on the v8
  object: wrap the channel of every configured entrypoint with a
  cache-aware `IoChannel`/`WorkerInterface`; leave the rest untouched.
  The globals only need the entrypoint name and the cache service
  designator (the `Worker.entrypointCaches` config).
- `src/workerd/server/workerd.capnp`: add to `Worker`

  ```capnp
  entrypointCaches @N :List(EntrypointCache);

  struct EntrypointCache {
    name @0 :Text;              # must match a validator entrypoint
    cache @1 :ServiceDesignator; # host cache external (per worker)
  }
  ```

  Absent list = no wrapping. A name that the validator did not report, or a
  cache designator that does not resolve, is a **config error** (fail closed).
- `vrt-config` (host) emits this only when the snapshot enables entrypoint
  cache; the `ServiceDesignator` names the per-worker host cache external
  (the same shape as the per-worker `vrt-cachectl-<id>` shim), never a
  tenant-visible env binding.

## Cache decorator

A Fetcher/channel decorator around one entrypoint:

1. Ask the cache service for a hit: send `{entrypoint, request}` (method, URL,
   headers; body only if the host protocol requires it). The **host** derives
   the key (`tenant/worker/entrypoint/version/path+query`, same `key_plan` as
   the HTTP path, with the configured entrypoint name) and returns either a
   stored response or MISS.
2. HIT: return the stored response; the inner entrypoint is never called.
3. MISS: call the inner entrypoint, return its response to the caller, and
   hand a **clone** to the cache service to store.
4. Store only cacheable responses: GET/HEAD, cacheable status, no
   `Set-Cookie`, body within the host's per-entry cap. Streaming, WebSocket,
   DO/RPC and non-cacheable responses pass through **uncached**.
5. Any cache-service error, timeout, or malformed reply degrades to the inner
   entrypoint (never a fake HIT). Every call is bounded by the configured
   timeout.

## Invariants

- The key includes the entrypoint and version; cross-entrypoint or cross-tenant
  reuse is impossible.
- The host applies the same RFC 9111/Vary/tags/SWR/shared-tier policy and the
  same purge fan-out as the HTTP path; purge needs no fork change.
- Only stateless fetch entrypoints named in the config are wrapped. DO,
  workflow and RPC entrypoints are excluded.
- Unknown name, unresolvable service, or a missing capability bit fails closed.
- No config = no behavior change (the current default).

## Tests

- Workerd config: parse the new field; reject an unknown name and a missing
  cache service.
- API test with a mock cache service: MISS calls the entrypoint and stores;
  HIT skips it; `Set-Cookie`, HEAD and streaming responses are not stored.
- VRT contract: `vrt-config` emits the field only when the snapshot enables it;
  the host external roundtrip (hit/miss/store/purge).
- E2E (all-in-one): a worker whose default handler calls a configured named
  entrypoint via `ctx.exports`; MISS then HIT, purge then MISS.

## Rollout

1. Fork pin: a new `vrt-*` release with this change.
2. `vrt-config`: emit the field from the snapshot (host side).
3. Control plane: `cache.entrypoints` + a cell capability
   (`cacheEntrypoints`); default off, rejected until the cell reports it.
4. Docs/CLI: expose the per-entrypoint switch after the runtime pin lands.

## Open questions

- Entrypoint discovery: the validator reports the exports; the config names
  must be validated against that list rather than trusted.
- Streaming policy: cache only fully buffered responses; document that
  streaming entrypoints are never cached.
- Transport: reuse the per-worker unix-socket external mechanism (preferred)
  or add a dedicated one.
