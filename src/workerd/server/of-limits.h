// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

// Per-Worker resource limits for statically configured Workers (the OF fork's `limits` group in
// `workerd.capnp`).
//
// workerd's standalone server ships `NullIsolateLimitEnforcer` / `NullLimitEnforcer`, so a config
// Worker runs unbounded. This module implements the same interfaces for one Worker:
//
// - CPU: a per-invocation budget accumulated from the thread CPU clock across `enterJs()`
//   scopes. A process-global watchdog samples the JS thread's CPU every 5 ms and terminates the
//   isolate through V8 once the budget is spent, so IoContext reports `EXCEEDED_CPU` and the
//   exception carries `CPU_LIMIT_DETAIL_ID`.
// - Subrequests: a per-invocation count checked before each outbound subrequest, throwing
//   `Error: Too many subrequests.` before the request has any effect.
// - Outbound connections: a per-invocation cap on how many outbound subrequests are in flight at
//   once. A request past the cap waits for a connection to free up rather than failing, as
//   Cloudflare documents for the dimension; the slot is held for as long as the caller keeps the
//   client (normally until the response body is read).
// - Startup CPU: every startup entry point (module compilation, main-module resolution, top-level
//   evaluation) runs under a fixed 1 second CPU budget -- Cloudflare's documented Worker startup
//   limit -- measured with the same thread clock and enforced by the same watchdog. An overrun
//   fails the Worker's startup with the CPU-limit exception instead of hanging the process. The
//   budget is per entry point rather than cumulative: a standalone workerd pays a large fixed CPU
//   cost to bootstrap its isolate before any Worker code runs, and charging that to the Worker
//   would fail it long before 1 second of its own work.
//
// Zero always means "unlimited". Even with every dimension at zero a Worker still runs on the
// enforcers here, because the per-turn CPU accounting doubles as the runtime's CPU measurement:
// `reportMetrics()` attributes the measured time to the request's observer, which reports it as
// the invocation's trace outcome `cpuTime` -- for limited and unlimited Workers alike. An
// unlimited Worker is only ever measured, and only when the invocation is traced (nobody else
// consumes the outcome): nothing throws, no watchdog turn is registered, and every enforcement
// hook behaves exactly as upstream's enforcers.
//
// Memory (`limits.memoryMb`) is upstream's: `SingleTenantIsolateLimitEnforcer` and
// `SingleTenantLimitEnforcer` enforce it. The enforcers here wrap upstream's pair and delegate the
// memory pieces to them, so a Worker with both CPU and memory limits gets both.
//
// Everything here is standalone-server policy, deliberately kept out of the shared I/O core: the
// shared code only calls the generic `LimitEnforcer` / `IsolateLimitEnforcer` hooks.

#include <workerd/io/limit-enforcer.h>
#include <workerd/io/outcome.capnp.h>
#include <workerd/io/tracked-wasm-instance.h>
#include <workerd/util/strong-bool.h>

#include <v8-isolate.h>

#include <kj/memory.h>
#include <kj/mutex.h>
#include <kj/refcount.h>
#include <kj/thread.h>
#include <kj/time.h>
#include <kj/vector.h>

#include <atomic>
#include <cstdint>

namespace workerd {

namespace jsg {
class IsolateLiveness;
}  // namespace jsg

// Whether the invocation enforcer measures CPU time even without a configured `cpuMs` budget.
// Measurement costs a thread-CPU-clock read at each end of every outermost JS turn, so it is only
// worthwhile when someone consumes the trace outcome (tails or a trace exporter) -- or when a
// budget is enforced, which needs the same reading anyway.
WD_STRONG_BOOL(MeasureCpu);

// The OF dimensions of a config Worker's `limits` group (memory is upstream's). 0 means the
// dimension is unlimited.
struct OfWorkerLimits {
  uint32_t cpuMs = 0;
  uint32_t subRequests = 0;
  uint32_t outboundConnections = 0;

  // Whether a per-invocation `LimitEnforcer` is needed (CPU, subrequests or connections).
  bool hasInvocationLimits() const {
    return cpuMs != 0 || subRequests != 0 || outboundConnections != 0;
  }

  // Whether any OF limit is configured. When false the Worker keeps upstream's enforcers.
  bool any() const {
    return hasInvocationLimits();
  }
};

// The documented merge for a nested limit ("the lower of the two limits is used"): a set
// dimension wins over 0 (unlimited), the smaller set value wins otherwise.
constexpr uint32_t ofLowerOf(uint32_t a, uint32_t b) {
  return a == 0 ? b : b == 0 ? a : (a < b ? a : b);
}

constexpr OfWorkerLimits ofLowerOf(OfWorkerLimits a, OfWorkerLimits b) {
  return {.cpuMs = ofLowerOf(a.cpuMs, b.cpuMs),
    .subRequests = ofLowerOf(a.subRequests, b.subRequests),
    .outboundConnections = ofLowerOf(a.outboundConnections, b.outboundConnections)};
}

// Cloudflare's documented Worker startup limit: 1 second of CPU per startup entry point. Not
// configurable, and only enforced for a Worker that runs on the enforcing enforcer (any configured
// OF `limits` dimension, or a dynamic worker): any other static Worker keeps upstream's enforcers and
// therefore unmodified workerd behavior.
constexpr kj::Duration OF_STARTUP_CPU_BUDGET = 1000 * kj::MILLISECONDS;

// The budget for a Python Worker's startup entry point (`enterStartupPython()`). A Python top level
// first boots Pyodide inside the isolate, and without a memory snapshot that interpreter bootstrap
// alone costs more than one second of CPU before any Worker code runs. Like the isolate bootstrap
// the JS budget already leaves out, that is the runtime's fixed cost, not the Worker's, so Python
// startup gets a wider runaway guard: still measured and enforced by the same watchdog, and still
// failing closed, but sized for the interpreter bootstrap rather than for Cloudflare's JS limit.
constexpr kj::Duration OF_PYTHON_STARTUP_CPU_BUDGET = 10 * kj::SECONDS;

// The stable exception Cloudflare's embedder throws for the CPU limit: an `Error` carrying the
// detail id that turns a termination into the matching `EventOutcome`.
kj::Exception ofCpuLimitException();
// A startup overrun. Carries `CPU_LIMIT_DETAIL_ID`, like the per-invocation exception, so the
// failure maps to Cloudflare's exceeded-CPU outcome (HTTP 1102) wherever it is reported.
kj::Exception ofStartupCpuLimitException();

class OfInvocationLimitState;

// The isolate-level state one isolate shares with its invocations.
//
// The isolate enforcer owns it along with the isolate; every request enforcer holds a reference.
// The termination counter is atomic because the watchdog thread increments it.
class OfIsolateLimitState final: public kj::AtomicRefcounted {
 public:
  OfIsolateLimitState();
  // Out of line: the liveness type is only forward-declared here.
  ~OfIsolateLimitState() noexcept(false);

  // Called once from the isolate enforcer's `customizeIsolate()`. The liveness object outlives
  // the isolate and reports it dead once V8 tears it down, so the watchdog can hold it safely.
  void setIsolateLiveness(kj::Arc<const jsg::IsolateLiveness> liveness);

  // Thread-safe: requests V8 termination of the isolate, a no-op once the isolate is gone.
  void terminateIsolate();

  // Records that a termination was requested for a limit, so a turn that catches a termination
  // can attribute it even when its own invocation is not the one that overran.
  void noteLimitTermination();
  bool hasPendingLimitTermination() const;
  // Consumes one outstanding limit termination, if any. Returns whether one was outstanding.
  bool consumeLimitTermination();

  // Drops any outstanding termination and cancels the V8 termination flag. Called before running
  // JS, when no JS is executing, so a termination requested for a turn that already ended cannot
  // kill the next one.
  void cancelPendingLimitTerminations();

 private:
  kj::MutexGuarded<kj::Maybe<kj::Arc<const jsg::IsolateLiveness>>> liveness;
  std::atomic<uint32_t> pendingLimitTerminations{0};
};

// The per-invocation accounting (one IoContext) shared with the watchdog.
class OfInvocationLimitState final: public kj::AtomicRefcounted {
 public:
  explicit OfInvocationLimitState(kj::Own<OfIsolateLimitState> isolateState)
      : isolateState(kj::mv(isolateState)) {}

  // Marks the invocation as over its CPU budget. `requestTermination` is false when the budget
  // ran out between turns, where terminating would leave V8's flag set for the next turn.
  void markCpuExceeded(bool requestTermination);

  bool cpuExceeded() const {
    return cpuExceededFlag.load(std::memory_order_relaxed);
  }

  // The outcome to report, or none when this invocation has not exceeded a limit.
  kj::Maybe<EventOutcome> getLimitsExceeded() const;
  // The stable exception for the violation, or none.
  kj::Maybe<kj::Exception> getException() const;

  // Starts a new budget (actor event admission).
  void reset();

 private:
  kj::Own<OfIsolateLimitState> isolateState;
  std::atomic<bool> cpuExceededFlag{false};
};

// Bounds how many outbound connections one invocation may have in flight.
//
// Cloudflare documents the dimension as "at most N simultaneous outbound connections; a further
// request waits for one to become free", so acquire() queues rather than throws: the promise
// resolves, in arrival order, once a slot is available, and every slot is returned by dropping its
// lease. A slot is state rather than a budget: a new actor event (`topUpActor()`) does not reset
// it, and an invocation that ends with connections still open frees them as it drops its clients.
class OfOutboundConnections final: public kj::AtomicRefcounted {
 public:
  explicit OfOutboundConnections(uint32_t limit): limit(limit) {}

  // Waits for a connection slot and returns its lease; dropping the lease frees the slot. Only
  // called for the invocation that owns this object, from the IoContext's thread.
  kj::Promise<kj::Own<void>> acquire();

  // Internal, for the lease and for cancelled acquisitions.
  void release();
  void abandon(uint64_t id);

 private:
  struct Waiter {
    uint64_t id;
    kj::Own<kj::PromiseFulfiller<kj::Own<void>>> fulfiller;
  };
  struct State {
    // Slots handed out but not yet returned, including one queued request that has been promised
    // the next free slot.
    uint32_t inUse = 0;
    uint64_t nextId = 1;
    // Queued acquisitions, oldest first.
    kj::Vector<kj::Own<Waiter>> queue;
  };

  const uint32_t limit;
  kj::MutexGuarded<State> state;
};

// Samples the CPU clock of every thread running limited JavaScript and terminates the isolates of
// invocations that have spent their budget.
//
// The sampling thread does no KJ I/O and takes no isolate lock: it only reads a thread CPU clock
// and calls V8's thread-safe `TerminateExecution()`.
class OfLimitWatchdog final {
 public:
  // The sampling cadence; the worst-case overshoot of a CPU budget. Not tunable.
  static constexpr kj::Duration SAMPLE_INTERVAL = 5 * kj::MILLISECONDS;

  // The process-global watchdog. Never destroyed: it may outlive static destructors.
  static OfLimitWatchdog& instance();

  // Whether thread CPU accounting is available on this platform (`cpuMs` fails closed otherwise).
  static bool isSupported();

  // CPU time consumed by the calling thread so far, or none when unavailable.
  static kj::Maybe<kj::Duration> currentThreadCpu();

  struct Token {
    uint64_t epoch = 0;
    uint64_t threadHandle = 0;
    bool valid = false;
  };

  // Registers one JS turn of `invocation` on the calling thread. `startCpu` and `remaining` come
  // from the caller's clock reading, so accounting and enforcement share one deadline.
  Token registerTurn(
      kj::Own<OfInvocationLimitState> invocation, kj::Duration startCpu, kj::Duration remaining);

  // Unregisters the turn. Must be called on the thread that registered it.
  void finishTurn(const Token& token);

  // One sampling sweep, exposed so tests can drive it without a thread.
  void pollOnce();

  // `startThread` is false in tests; production uses the `instance()` watchdog.
  explicit OfLimitWatchdog(bool startThread);
  ~OfLimitWatchdog() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(OfLimitWatchdog);

 private:
  struct Turn {
    uint64_t epoch;
    kj::Own<OfInvocationLimitState> invocation;
    uint64_t threadHandle;
    kj::Duration deadline;
  };

  void loop();
  void ensureThreadStarted();

  const bool startThread;
  kj::MutexGuarded<kj::Vector<Turn>> turns;
  std::atomic<uint64_t> nextEpoch{1};
  std::atomic<bool> threadStarted{false};
  std::atomic<bool> stopThread{false};
  kj::Maybe<kj::Own<kj::Thread>> thread;
};

// The `LimitEnforcer` of one invocation. Every Worker gets one: with a configured limit it
// enforces, without one it only measures CPU. `inner` is upstream's enforcer for the same
// invocation (memory); every hook that concerns memory is forwarded to it. Tests may omit it.
class OfLimitEnforcer final: public LimitEnforcer, public kj::Refcounted {
 public:
  OfLimitEnforcer(OfWorkerLimits limits,
      kj::Own<OfIsolateLimitState> isolateState,
      kj::Maybe<kj::Own<LimitEnforcer>> inner = kj::none,
      MeasureCpu measureCpu = MeasureCpu::NO);

  // ---------------------------------------------------------------------------
  // LimitEnforcer

  kj::Own<void> enterJs(jsg::Lock& lock, IoContext& context) override;
  void topUpActor() override;
  void newSubrequest(bool isInHouse) override;
  kj::Maybe<kj::Promise<kj::Own<void>>> newOutboundConnection(bool isInHouse) override;
  void newKvRequest(KvOpType) override {}
  void newAnalyticsEngineRequest() override;
  kj::Promise<void> limitDrain() override;
  kj::Promise<void> limitScheduled() override;
  kj::Duration getAlarmLimit() override;
  size_t getBufferingLimit() override;
  kj::Maybe<EventOutcome> getLimitsExceeded() override;
  kj::Promise<void> onLimitsExceeded() override;
  void setCpuLimitNearlyExceededCallback(kj::Function<void()>) override {}
  void requireLimitsNotExceeded() override;
  void reportMetrics(RequestObserver&) override;
  kj::Duration consumeTimeElapsedForPeriodicLogging() override {
    return 0 * kj::SECONDS;
  }
  size_t getSqliteMemoryUsage() const override;

 private:
  // A nested class, so it can call the private endJs().
  class JsScope;

  // The OF part of enterJs(): CPU accounting and the stable-exception check.
  kj::Own<void> enterOfJs();
  // Throws this invocation's stable limit exception if it has exceeded one.
  void throwIfExceeded();
  // Bills the turn that just ended and clears the per-turn state.
  void endJs();
  kj::Duration cpuBudget() const;

  const OfWorkerLimits limits;
  const MeasureCpu measureCpu;
  kj::Own<OfIsolateLimitState> isolateState;
  kj::Own<OfInvocationLimitState> invocation;
  kj::Maybe<kj::Own<LimitEnforcer>> inner;

  // The invocation's outbound-connection slots, when the dimension is limited.
  kj::Maybe<kj::Own<OfOutboundConnections>> outboundConnections;

  // All below are touched only on the invocation's own thread (IoContext cannot switch threads):
  // the turn scopes under the isolate lock, the reports from request delivery and teardown.
  //
  // `cpuUsed` is the invocation's measured CPU so far (its budget consumption when `cpuMs` is
  // set). `cpuReported` is how much of it reportMetrics() has already attributed, so a request
  // reported twice -- once when a later request is delivered, again when it is destroyed -- is
  // never double counted.
  kj::Duration cpuUsed = 0 * kj::SECONDS;
  kj::Duration cpuReported = 0 * kj::SECONDS;
  uint32_t subrequestsUsed = 0;
  uint32_t aeEventsUsed = 0;
  uint32_t jsScopeDepth = 0;
  kj::Maybe<kj::Duration> jsStart;
  kj::Maybe<OfLimitWatchdog::Token> token;
};

// The `IsolateLimitEnforcer` of a Worker with at least one OF limit. It adds the startup CPU budget
// and the isolate liveness the watchdog needs, and forwards everything else -- the heap limit, its
// condemnation and upstream's lazy-start guard -- to `inner`, upstream's enforcer for the isolate.
class OfIsolateLimitEnforcer final: public IsolateLimitEnforcer {
 public:
  OfIsolateLimitEnforcer(kj::Own<IsolateLimitEnforcer> inner, kj::Own<OfIsolateLimitState> state);

  // ---------------------------------------------------------------------------
  // IsolateLimitEnforcer

  v8::Isolate::CreateParams getCreateParams() override;
  void customizeIsolate(v8::Isolate* isolate) override;
  ActorCacheSharedLruOptions getActorCacheLruOptions() override;
  kj::Own<void> enterStartupJs(
      jsg::Lock& lock, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const override;
  kj::Own<void> enterStartupPython(
      jsg::Lock& lock, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const override;
  kj::Own<void> enterDynamicImportJs(
      jsg::Lock& lock, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const override;
  kj::Own<void> enterLoggingJs(
      jsg::Lock& lock, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const override;
  kj::Own<void> enterInspectorJs(
      jsg::Lock& lock, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const override;
  void completedRequest(kj::StringPtr id) const override {
    inner->completedRequest(id);
  }
  bool exitJs(jsg::Lock& lock) const override;
  void reportMetrics(IsolateObserver& metrics) const override {
    inner->reportMetrics(metrics);
  }
  kj::Maybe<size_t> checkPbkdfIterations(jsg::Lock& lock, size_t iterations) const override {
    return inner->checkPbkdfIterations(lock, iterations);
  }
  bool hasExcessivelyExceededHeapLimit() const override;
  const TrackedWasmInstanceList& getTrackedWasmInstances() const override {
    return inner->getTrackedWasmInstances();
  }

 private:
  // Opens one startup scope under `budget` (`OF_STARTUP_CPU_BUDGET` for JS,
  // `OF_PYTHON_STARTUP_CPU_BUDGET` for Python). Shared by `enterStartupJs()` and
  // `enterStartupPython()`. Throws (and records the error in `limitErrorOrTime`) when the budget is
  // already spent or cannot be measured.
  kj::Own<void> enterStartupScope(
      kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime, kj::Duration budget) const;

  kj::Own<IsolateLimitEnforcer> inner;
  // Mutable: the startup scopes are opened from the const `enterStartupJs()` / `enterStartupPython()`
  // overrides, and they must hold a reference to the state sharing the startup budget.
  mutable kj::Own<OfIsolateLimitState> state;
};

}  // namespace workerd
