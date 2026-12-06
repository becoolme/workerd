// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "of-limits.h"

#include <workerd/io/actor-cache.h>
#include <workerd/io/io-context.h>
#include <workerd/jsg/exception.h>
#include <workerd/jsg/setup.h>
#include <workerd/util/exception.h>

#include <v8-statistics.h>

#include <kj/debug.h>
#include <kj/thread.h>

#if defined(__linux__)
#include <pthread.h>
#include <time.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <mach/thread_act.h>
#include <mach/thread_info.h>
#endif

#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>
#include <thread>

namespace workerd {

namespace {

// =======================================================================================
// Thread CPU clock
//
// The budget must follow CPU time actually spent running JavaScript, never wall time: awaiting
// I/O or waiting for the isolate lock must not be billed. Each platform has a per-thread CPU
// clock; the watchdog also needs to read *another* live thread's clock, which is why the handle
// is captured when a turn starts.

#if defined(__linux__)

kj::Duration durationFromTimespec(const struct timespec& ts) {
  return ts.tv_sec * kj::SECONDS + ts.tv_nsec * kj::NANOSECONDS;
}

kj::Maybe<kj::Duration> readCurrentThreadCpu() {
  struct timespec ts;
  if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) != 0) return kj::none;
  return durationFromTimespec(ts);
}

kj::Maybe<uint64_t> captureThreadHandle() {
  static_assert(sizeof(pthread_t) <= sizeof(uint64_t), "pthread_t does not fit in a handle");
  pthread_t self = pthread_self();
  uint64_t handle = 0;
  std::memcpy(&handle, &self, sizeof(self));
  return handle;
}

kj::Maybe<kj::Duration> readThreadCpu(uint64_t handle) {
  pthread_t thread;
  std::memcpy(&thread, &handle, sizeof(thread));
  clockid_t clockId;
  // ESRCH when the thread has exited: nothing left to sample.
  if (pthread_getcpuclockid(thread, &clockId) != 0) return kj::none;
  struct timespec ts;
  if (clock_gettime(clockId, &ts) != 0) return kj::none;
  return durationFromTimespec(ts);
}

void releaseThreadHandle(uint64_t) {}

#elif defined(__APPLE__)

kj::Maybe<kj::Duration> readMachThreadCpu(mach_port_t thread) {
  thread_basic_info_data_t info;
  mach_msg_type_number_t count = THREAD_BASIC_INFO_COUNT;
  if (thread_info(thread, THREAD_BASIC_INFO, reinterpret_cast<thread_info_t>(&info), &count) !=
      KERN_SUCCESS) {
    return kj::none;
  }
  return info.user_time.seconds * kj::SECONDS + info.user_time.microseconds * kj::MICROSECONDS +
      info.system_time.seconds * kj::SECONDS + info.system_time.microseconds * kj::MICROSECONDS;
}

kj::Maybe<kj::Duration> readCurrentThreadCpu() {
  mach_port_t self = mach_thread_self();
  KJ_DEFER(mach_port_deallocate(mach_task_self(), self));
  return readMachThreadCpu(self);
}

kj::Maybe<uint64_t> captureThreadHandle() {
  // The send right carries an extra reference, released by releaseThreadHandle() when the turn
  // ends on the owning thread.
  return static_cast<uint64_t>(mach_thread_self());
}

kj::Maybe<kj::Duration> readThreadCpu(uint64_t handle) {
  return readMachThreadCpu(static_cast<mach_port_t>(handle));
}

void releaseThreadHandle(uint64_t handle) {
  mach_port_deallocate(mach_task_self(), static_cast<mach_port_t>(handle));
}

#else

// No per-thread CPU clock: `cpuMs` fails closed (see OfLimitEnforcer::enterJs).
kj::Maybe<kj::Duration> readCurrentThreadCpu() {
  return kj::none;
}
kj::Maybe<uint64_t> captureThreadHandle() {
  return kj::none;
}
kj::Maybe<kj::Duration> readThreadCpu(uint64_t) {
  return kj::none;
}
void releaseThreadHandle(uint64_t) {}

#endif

}  // namespace

// =======================================================================================
// Limits and stable exceptions

uint64_t ofMemoryLimitBytes(uint32_t memoryMb) {
  return static_cast<uint64_t>(memoryMb) << 20;
}

bool ofMemoryBudgetExceeded(uint32_t memoryMb, uint64_t heapBytes, uint64_t externalBytes) {
  if (memoryMb == 0) return false;
  auto budget = ofMemoryLimitBytes(memoryMb);
  if (heapBytes > budget) return true;
  // Written so the sum cannot overflow: `budget - heapBytes` is the headroom left for external
  // memory.
  return externalBytes > budget - heapBytes;
}

kj::Exception ofCpuLimitException() {
  auto e = JSG_KJ_EXCEPTION(OVERLOADED, Error, "Worker exceeded CPU time limit.");
  e.setDetail(CPU_LIMIT_DETAIL_ID, kj::heapArray<kj::byte>(0));
  return e;
}

kj::Exception ofMemoryLimitException() {
  auto e = JSG_KJ_EXCEPTION(OVERLOADED, Error, "Worker has exceeded memory limit.");
  e.setDetail(MEMORY_LIMIT_DETAIL_ID, kj::heapArray<kj::byte>(0));
  return e;
}

kj::Exception ofStartupCpuLimitException() {
  // Cloudflare's own wording for the deployment error a top level that overruns produces. The
  // detail id is what turns the failure into an exceeded-CPU outcome downstream.
  auto e = JSG_KJ_EXCEPTION(OVERLOADED, Error, "Script startup exceeded CPU time limit.");
  e.setDetail(CPU_LIMIT_DETAIL_ID, kj::heapArray<kj::byte>(0));
  return e;
}

// =======================================================================================
// OfOutboundConnections

namespace {

// A held connection slot: dropping it hands the slot to the next queued acquisition.
class OfConnectionLease final {
 public:
  explicit OfConnectionLease(kj::Own<OfOutboundConnections> slots): slots(kj::mv(slots)) {}
  ~OfConnectionLease() noexcept(false) {
    slots->release();
  }
  KJ_DISALLOW_COPY_AND_MOVE(OfConnectionLease);

 private:
  kj::Own<OfOutboundConnections> slots;
};

}  // namespace

kj::Promise<kj::Own<void>> OfOutboundConnections::acquire() {
  // The common case: a slot is free, so no promise machinery is needed at all.
  {
    auto lock = state.lockExclusive();
    if (lock->inUse < limit && lock->queue.empty()) {
      ++lock->inUse;
      kj::Own<void> lease = kj::heap<OfConnectionLease>(kj::atomicAddRef(*this));
      return kj::mv(lease);
    }
  }

  auto paf = kj::newPromiseAndFulfiller<kj::Own<void>>();
  uint64_t waiterId = 0;
  {
    auto lock = state.lockExclusive();
    waiterId = lock->nextId++;
    lock->queue.add(kj::heap<Waiter>(Waiter{waiterId, kj::mv(paf.fulfiller)}));
  }

  // A cancelled acquisition (the fetch was aborted, or the invocation ended) must give up its place
  // in line, or a slot could later be handed to a request that is no longer waiting.
  return kj::mv(paf.promise).attach(
      kj::defer([self = kj::atomicAddRef(*this), waiterId]() mutable { self->abandon(waiterId); }));
}

void OfOutboundConnections::release() {
  kj::Own<kj::PromiseFulfiller<kj::Own<void>>> wake;
  {
    auto lock = state.lockExclusive();
    if (lock->queue.empty()) {
      KJ_REQUIRE(lock->inUse > 0, "an outbound connection slot was released twice");
      --lock->inUse;
      return;
    }
    // Hand the slot straight to the oldest waiter: the count stays the same, and the waiter holds
    // the slot from the moment its promise is fulfilled.
    wake = kj::mv(lock->queue[0]->fulfiller);
    for (uint i = 0; i + 1 < lock->queue.size(); ++i) {
      lock->queue[i] = kj::mv(lock->queue[i + 1]);
    }
    lock->queue.removeLast();
  }

  // Fulfilled outside the lock: the continuation resumes synchronously and may acquire another
  // slot of its own.
  kj::Own<void> lease = kj::heap<OfConnectionLease>(kj::atomicAddRef(*this));
  wake->fulfill(kj::mv(lease));
}

void OfOutboundConnections::abandon(uint64_t id) {
  auto lock = state.lockExclusive();
  for (uint i = 0; i < lock->queue.size(); ++i) {
    if (lock->queue[i]->id != id) continue;
    for (uint j = i; j + 1 < lock->queue.size(); ++j) {
      lock->queue[j] = kj::mv(lock->queue[j + 1]);
    }
    lock->queue.removeLast();
    return;
  }
  // Not queued any more: either it already took delivery of a slot (which then travels with the
  // fulfilled promise) or it never queued.
}


// =======================================================================================
// OfInvocationLimitState

void OfInvocationLimitState::markCpuExceeded(bool requestTermination) {
  // Only the first mark requests termination; the watchdog samples every 5 ms until the turn
  // unwinds, and each extra call must not post another termination.
  if (cpuExceededFlag.exchange(true, std::memory_order_relaxed)) return;
  if (requestTermination) {
    // Note before terminating: the turn that catches the termination may not be this invocation
    // (a turn can end between two watchdog samples), and the note lets it be attributed.
    isolateState->noteLimitTermination();
    isolateState->terminateIsolate();
  }
}

void OfInvocationLimitState::markMemoryExceeded(bool requestTermination) {
  if (memoryExceededFlag.exchange(true, std::memory_order_relaxed)) return;
  if (requestTermination) {
    isolateState->noteLimitTermination();
    isolateState->terminateIsolate();
  }
}

kj::Maybe<EventOutcome> OfInvocationLimitState::getLimitsExceeded() const {
  // A run that exceeds both is reported as memory: the heap limit is the more terminal one.
  if (memoryExceeded()) return EventOutcome::EXCEEDED_MEMORY;
  if (cpuExceeded()) return EventOutcome::EXCEEDED_CPU;
  return kj::none;
}

kj::Maybe<kj::Exception> OfInvocationLimitState::getException() const {
  if (memoryExceeded()) return ofMemoryLimitException();
  if (cpuExceeded()) return ofCpuLimitException();
  return kj::none;
}

void OfInvocationLimitState::reset() {
  cpuExceededFlag.store(false, std::memory_order_relaxed);
  memoryExceededFlag.store(false, std::memory_order_relaxed);
}

// =======================================================================================
// OfIsolateLimitState

OfIsolateLimitState::OfIsolateLimitState() = default;
OfIsolateLimitState::~OfIsolateLimitState() noexcept(false) = default;

void OfIsolateLimitState::setIsolateLiveness(kj::Arc<const jsg::IsolateLiveness> value) {
  *liveness.lockExclusive() = kj::mv(value);
}

void OfIsolateLimitState::terminateIsolate() {
  auto lock = liveness.lockExclusive();
  KJ_IF_SOME(ref, *lock) {
    // The liveness object reports nullptr once V8 tears the isolate down, so this never
    // dereferences a destroyed isolate.
    if (auto* v8Isolate = ref->tryGetIsolate()) {
      v8Isolate->TerminateExecution();
    }
  }
}

void OfIsolateLimitState::noteLimitTermination() {
  pendingLimitTerminations.fetch_add(1, std::memory_order_relaxed);
}

bool OfIsolateLimitState::hasPendingLimitTermination() const {
  return pendingLimitTerminations.load(std::memory_order_relaxed) != 0;
}

bool OfIsolateLimitState::consumeLimitTermination() {
  uint32_t value = pendingLimitTerminations.load(std::memory_order_relaxed);
  while (value != 0) {
    if (pendingLimitTerminations.compare_exchange_weak(
            value, value - 1, std::memory_order_relaxed)) {
      return true;
    }
  }
  return false;
}

void OfIsolateLimitState::cancelPendingLimitTerminations() {
  if (pendingLimitTerminations.exchange(0, std::memory_order_relaxed) == 0) return;
  auto lock = liveness.lockExclusive();
  KJ_IF_SOME(ref, *lock) {
    if (auto* v8Isolate = ref->tryGetIsolate()) {
      // Safe here only because the caller is between JS turns: no JS is executing.
      v8Isolate->CancelTerminateExecution();
    }
  }
}

void OfIsolateLimitState::setCurrentInvocation(OfInvocationLimitState& invocation) {
  currentInvocation.store(&invocation, std::memory_order_relaxed);
}

void OfIsolateLimitState::clearCurrentInvocation(OfInvocationLimitState& invocation) {
  OfInvocationLimitState* expected = &invocation;
  currentInvocation.compare_exchange_strong(
      expected, nullptr, std::memory_order_relaxed, std::memory_order_relaxed);
}

void OfIsolateLimitState::condemnMemory(v8::Isolate* isolate) {
  heapLimitHit.store(true, std::memory_order_relaxed);
  // The heap callback runs on the allocating JS thread, so the current invocation is the one to
  // blame. Without one (startup, GC from another thread) only the isolate flag is set.
  if (auto* invocation = currentInvocation.load(std::memory_order_relaxed)) {
    invocation->markMemoryExceeded(false);
  }
  noteLimitTermination();
  if (isolate != nullptr) {
    isolate->TerminateExecution();
  }
}

// =======================================================================================
// OfLimitWatchdog

OfLimitWatchdog::OfLimitWatchdog(bool startThread): startThread(startThread) {}

OfLimitWatchdog::~OfLimitWatchdog() noexcept(false) {
  stopThread.store(true, std::memory_order_relaxed);
  // Dropping the Thread joins it (kj::Thread's destructor joins).
  thread = kj::none;
}

OfLimitWatchdog& OfLimitWatchdog::instance() {
  // Intentionally leaked: static destructors may run after V8 teardown, and the watchdog thread
  // is harmless until process exit.
  static OfLimitWatchdog* watchdog = new OfLimitWatchdog(true);
  return *watchdog;
}

bool OfLimitWatchdog::isSupported() {
#if defined(__linux__) || defined(__APPLE__)
  return true;
#else
  return false;
#endif
}

kj::Maybe<kj::Duration> OfLimitWatchdog::currentThreadCpu() {
  return readCurrentThreadCpu();
}

void OfLimitWatchdog::ensureThreadStarted() {
  if (!startThread) return;
  if (threadStarted.exchange(true, std::memory_order_relaxed)) return;
  thread = kj::heap<kj::Thread>([this]() { loop(); });
}

OfLimitWatchdog::Token OfLimitWatchdog::registerTurn(
    kj::Own<OfInvocationLimitState> invocation, kj::Duration startCpu, kj::Duration remaining) {
  if (!isSupported()) return {};
  ensureThreadStarted();

  KJ_IF_SOME(threadHandle, captureThreadHandle()) {
    Token token;
    token.epoch = nextEpoch.fetch_add(1, std::memory_order_relaxed);
    token.threadHandle = threadHandle;
    token.valid = true;

    auto turnsLock = turns.lockExclusive();
    turnsLock->add(Turn{
      .epoch = token.epoch,
      .invocation = kj::mv(invocation),
      .threadHandle = token.threadHandle,
      .deadline = startCpu + remaining,
    });
    return token;
  }
  return {};
}

void OfLimitWatchdog::finishTurn(const Token& token) {
  if (!token.valid) return;
  auto turnsLock = turns.lockExclusive();
  for (uint i = 0; i < turnsLock->size(); ++i) {
    if ((*turnsLock)[i].epoch != token.epoch) continue;
    releaseThreadHandle(token.threadHandle);
    for (uint j = i; j + 1 < turnsLock->size(); ++j) {
      (*turnsLock)[j] = kj::mv((*turnsLock)[j + 1]);
    }
    turnsLock->removeLast();
    return;
  }
}

void OfLimitWatchdog::pollOnce() {
  auto turnsLock = turns.lockExclusive();
  for (auto& turn: *turnsLock) {
    KJ_IF_SOME(cpu, readThreadCpu(turn.threadHandle)) {
      if (cpu < turn.deadline) continue;
      // Terminate while still holding the registry lock. A turn cannot unregister without the
      // lock, so the per-invocation budget cannot be spent while this termination is decided.
      turn.invocation->markCpuExceeded(true);
    }
  }
}

void OfLimitWatchdog::loop() {
  constexpr int64_t sampleNs = SAMPLE_INTERVAL / kj::NANOSECONDS;
  while (!stopThread.load(std::memory_order_relaxed)) {
    pollOnce();
    std::this_thread::sleep_for(std::chrono::nanoseconds(sampleNs));
  }
}

// =======================================================================================
// OfLimitEnforcer

namespace {

// The invocation's connection slots, or none when the dimension is unlimited.
kj::Maybe<kj::Own<OfOutboundConnections>> newOutboundConnections(uint32_t limit) {
  if (limit == 0) return kj::none;
  return kj::atomicRefcounted<OfOutboundConnections>(limit);
}

}  // namespace

OfLimitEnforcer::OfLimitEnforcer(
    OfWorkerLimits limits, kj::Own<OfIsolateLimitState> isolateState)
    : limits(limits),
      isolateState(kj::mv(isolateState)),
      invocation(kj::atomicRefcounted<OfInvocationLimitState>(
          kj::atomicAddRef(*this->isolateState))),
      outboundConnections(newOutboundConnections(limits.outboundConnections)) {}

kj::Duration OfLimitEnforcer::cpuBudget() const {
  return static_cast<int64_t>(limits.cpuMs) * kj::MILLISECONDS;
}

void OfLimitEnforcer::throwIfExceeded() {
  KJ_IF_SOME(e, invocation->getException()) {
    // About to throw instead of running JS: no termination may be left pending, or V8 would
    // terminate the next turn (possibly another request) once it starts.
    isolateState->cancelPendingLimitTerminations();
    kj::throwRecoverableException(kj::mv(e));
  }
}

class OfLimitEnforcer::JsScope final {
 public:
  explicit JsScope(OfLimitEnforcer& enforcer): enforcer(enforcer) {}
  ~JsScope() noexcept(false) {
    enforcer.endJs();
  }
  KJ_DISALLOW_COPY_AND_MOVE(JsScope);

 private:
  OfLimitEnforcer& enforcer;
};

kj::Own<void> OfLimitEnforcer::enterJs(jsg::Lock& lock, IoContext& context) {
  throwIfExceeded();

  if (jsScopeDepth > 0) {
    // Nested turn: the outer scope already registered it and bills the whole interval.
    ++jsScopeDepth;
    return kj::heap<JsScope>(*this);
  }

  if (limits.cpuMs != 0 && !OfLimitWatchdog::isSupported()) {
    // Fail closed: a configured CPU budget that cannot be enforced must not silently run
    // unbounded.
    JSG_FAIL_REQUIRE(Error, "CPU limits are not supported on this platform.");
  }

  // No JS is running here, so a termination left behind by a turn that ended between watchdog
  // samples can be cancelled safely.
  isolateState->cancelPendingLimitTerminations();

  if (limits.memoryMb != 0) {
    // V8's heap constraint and its near-heap-limit callback only see the JavaScript heap; the
    // isolate's external memory (ArrayBuffer/WebAssembly backing stores, and the adjustment workerd
    // applies to subrequests) can pass the budget on its own, so account for it here.
    //
    // Over the budget, mark the invocation (so the outcome and logs say memory) and abort the
    // request rather than throwing: `enterJs()` is also entered by the turn that finishes
    // delivering a response, where an exception would abort the delivery and leave the client
    // hanging. `IoContext::abort()` is the path the runtime's own hang detection uses, and
    // `IoContext::onAbort()` rejects with this exception, so the request fails cleanly.
    v8::HeapStatistics stats;
    lock.v8Isolate->GetHeapStatistics(&stats);
    if (ofMemoryBudgetExceeded(
            limits.memoryMb, stats.total_heap_size(), stats.external_memory())) {
      invocation->markMemoryExceeded(false);
      context.abort(ofMemoryLimitException());
    }
    isolateState->clearHeapLimit();
  }
  isolateState->setCurrentInvocation(*invocation);
  jsScopeDepth = 1;

  if (limits.cpuMs != 0) {
    KJ_IF_SOME(start, OfLimitWatchdog::currentThreadCpu()) {
      auto budget = cpuBudget();
      auto remaining = budget > cpuUsed ? budget - cpuUsed : 0 * kj::SECONDS;
      if (remaining == 0 * kj::SECONDS) {
        // The budget was already spent by earlier turns of this invocation. Nothing is running,
        // so do not request termination; just fail the turn.
        jsScopeDepth = 0;
        isolateState->clearCurrentInvocation(*invocation);
        invocation->markCpuExceeded(false);
        kj::throwRecoverableException(ofCpuLimitException());
      }
      jsStart = start;
      auto registered = OfLimitWatchdog::instance().registerTurn(
          kj::atomicAddRef(*invocation), start, remaining);
      if (!registered.valid) {
        jsScopeDepth = 0;
        isolateState->clearCurrentInvocation(*invocation);
        jsStart = kj::none;
        JSG_FAIL_REQUIRE(Error, "CPU limits are not supported on this platform.");
      }
      token = registered;
    } else {
      jsScopeDepth = 0;
      isolateState->clearCurrentInvocation(*invocation);
      JSG_FAIL_REQUIRE(Error, "CPU limits are not supported on this platform.");
    }
  }

  return kj::heap<JsScope>(*this);
}

void OfLimitEnforcer::endJs() {
  KJ_REQUIRE(jsScopeDepth > 0, "unbalanced JS scope");
  if (--jsScopeDepth > 0) return;

  KJ_IF_SOME(t, token) {
    OfLimitWatchdog::instance().finishTurn(t);
    token = kj::none;
  }
  isolateState->clearCurrentInvocation(*invocation);

  KJ_IF_SOME(start, jsStart) {
    KJ_IF_SOME(end, OfLimitWatchdog::currentThreadCpu()) {
      if (end > start) cpuUsed += end - start;
    }
    jsStart = kj::none;
  }

  if (limits.cpuMs != 0 && cpuUsed > cpuBudget()) {
    // The overrun was detected at the end of the turn, so there is nothing left to terminate.
    // Marking it makes the invocation fail its next check; the watchdog normally catches a long
    // overrun while JS is still running.
    invocation->markCpuExceeded(false);
  }
}

void OfLimitEnforcer::topUpActor() {
  throwIfExceeded();
  cpuUsed = 0 * kj::SECONDS;
  subrequestsUsed = 0;
  aeEventsUsed = 0;
  invocation->reset();
  isolateState->clearHeapLimit();
  // The outbound-connection slots are deliberately not touched: they describe connections that are
  // open right now, not a budget that a new event refills. A lease kept by a client from an earlier
  // event still holds its slot, and frees it when the client goes away.
}

void OfLimitEnforcer::newSubrequest(bool isInHouse) {
  throwIfExceeded();
  // `isInHouse` marks calls to a service provided internally (KV, R2, actor storage, ...). Like
  // Cloudflare's embedder, those are not charged to the external-subrequest budget.
  if (isInHouse || limits.subRequests == 0) return;
  if (subrequestsUsed >= limits.subRequests) {
    // Fail before the (N+1)th subrequest has any side effect.
    JSG_FAIL_REQUIRE(Error, "Too many subrequests.");
  }
  ++subrequestsUsed;
}

kj::Maybe<kj::Promise<kj::Own<void>>> OfLimitEnforcer::newOutboundConnection(bool isInHouse) {
  // A call into a service the platform provides internally (KV, R2, actor storage, ...) never
  // leaves the process, so it opens no outbound connection, exactly as it is not charged to the
  // subrequest budget.
  if (isInHouse) return kj::none;
  KJ_IF_SOME(slots, outboundConnections) {
    return slots->acquire();
  }
  return kj::none;
}

void OfLimitEnforcer::newAnalyticsEngineRequest() {
  throwIfExceeded();
  // Cloudflare caps writeDataPoint at 250 data points per invocation; the
  // budget is fixed there (no config knob), so mirror it as a constant.
  // https://developers.cloudflare.com/analytics/analytics-engine/limits/
  if (aeEventsUsed >= 250) {
    JSG_FAIL_REQUIRE(Error, "Too many Analytics Engine data points.");
  }
  ++aeEventsUsed;
}

kj::Promise<void> OfLimitEnforcer::limitDrain() {
  return kj::NEVER_DONE;
}

kj::Promise<void> OfLimitEnforcer::limitScheduled() {
  return kj::NEVER_DONE;
}

kj::Duration OfLimitEnforcer::getAlarmLimit() {
  return 15 * kj::MINUTES;
}

size_t OfLimitEnforcer::getBufferingLimit() {
  return kj::maxValue;
}

kj::Maybe<EventOutcome> OfLimitEnforcer::getLimitsExceeded() {
  return invocation->getLimitsExceeded();
}

kj::Promise<void> OfLimitEnforcer::onLimitsExceeded() {
  // Enforcement is V8 termination: once the watchdog calls TerminateExecution(), the running turn
  // throws immediately, so there is nothing to wait for here. (An invocation that is not running
  // JS cannot consume CPU.)
  return kj::NEVER_DONE;
}

void OfLimitEnforcer::requireLimitsNotExceeded() {
  KJ_IF_SOME(e, invocation->getException()) {
    isolateState->consumeLimitTermination();
    kj::throwRecoverableException(kj::mv(e));
  }
  // A termination our watchdog requested for a turn that already ended may arrive in this one.
  // Report it as a CPU overrun rather than letting IoContext fail on an unattributed
  // termination.
  if (isolateState->consumeLimitTermination()) {
    kj::throwRecoverableException(ofCpuLimitException());
  }
}

// =======================================================================================
// OfIsolateLimitEnforcer

OfIsolateLimitEnforcer::OfIsolateLimitEnforcer(
    uint32_t memoryMb, kj::Own<OfIsolateLimitState> state)
    : memoryMb(memoryMb),
      state(kj::mv(state)) {}

v8::Isolate::CreateParams OfIsolateLimitEnforcer::getCreateParams() {
  v8::Isolate::CreateParams params;
  if (memoryMb != 0) {
    // Size the young generation consistently with the old one so the whole JS heap, not just the
    // old generation, tracks the configured budget.
    v8::ResourceConstraints constraints;
    constraints.ConfigureDefaultsFromHeapSize(0, ofMemoryLimitBytes(memoryMb));
    params.constraints = constraints;
  }
  return params;
}

size_t OfIsolateLimitEnforcer::onNearHeapLimit(
    void* data, size_t currentHeapLimit, size_t) {
  auto& self = *static_cast<OfIsolateLimitEnforcer*>(data);
  self.state->condemnMemory(self.isolate);

  // V8 requires the callback to return a limit. Return one fixed ceiling — the configured budget
  // plus bounded emergency headroom — rather than growing by headroom on every call, so repeated
  // OOMs cannot creep the budget upward. If V8 is already at that ceiling, returning the current
  // limit tells it to abort; termination should have unwound the isolate by then.
  const size_t budget = ofMemoryLimitBytes(self.memoryMb);
  size_t headroom = budget / 8;
  headroom = std::max(headroom, static_cast<size_t>(1024 * 1024));
  headroom = std::min(headroom, static_cast<size_t>(16 * 1024 * 1024));
  const size_t ceiling =
      budget > std::numeric_limits<size_t>::max() - headroom ? budget : budget + headroom;
  if (currentHeapLimit < ceiling) {
    return ceiling;
  }
  return currentHeapLimit;
}

void OfIsolateLimitEnforcer::customizeIsolate(v8::Isolate* isolate) {
  this->isolate = isolate;
  state->setIsolateLiveness(jsg::IsolateBase::from(isolate).getIsolateLiveness());
  if (memoryMb != 0) {
    isolate->AddNearHeapLimitCallback(&onNearHeapLimit, this);
  }
}

ActorCacheSharedLruOptions OfIsolateLimitEnforcer::getActorCacheLruOptions() {
  // Durable Object cache sizing is not part of the Worker's heap budget; keep the standalone
  // defaults so a limited Worker behaves like an unlimited one here.
  return {.softLimit = 16 * (1ull << 20),
    .hardLimit = 128 * (1ull << 20),
    .staleTimeout = 30 * kj::SECONDS,
    .dirtyListByteLimit = 8 * (1ull << 20),
    .maxKeysPerRpc = 128,
    .neverFlush = true};
}

namespace {

// One startup JS entry point (`enterStartupJs()` / `enterStartupPython()`).
//
// It measures the thread CPU time the entry point spends, through the same watchdog that enforces
// the per-invocation CPU budget: the watchdog terminates the isolate once the deadline passes,
// which unwinds the top level instead of letting it spin forever.
//
// On destruction it leaves one of two things in `limitErrorOrTime`, which is exactly what the
// caller reads afterwards: the CPU-limit exception when the budget was exhausted, otherwise the
// CPU time this entry point used (which the callers report as the startup time).
class StartupJsScope final {
 public:
  StartupJsScope(kj::Own<OfIsolateLimitState> state,
      kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime,
      kj::Duration start,
      kj::Own<OfInvocationLimitState> invocation,
      OfLimitWatchdog::Token token)
      : state(kj::mv(state)),
        limitErrorOrTime(limitErrorOrTime),
        start(start),
        invocation(kj::mv(invocation)),
        token(token) {}

  ~StartupJsScope() noexcept(false) {
    OfLimitWatchdog::instance().finishTurn(token);

    kj::Duration elapsed = 0 * kj::SECONDS;
    KJ_IF_SOME(end, OfLimitWatchdog::currentThreadCpu()) {
      if (end > start) elapsed = end - start;
    }

    // The scope is over, so no JS is running: a termination the watchdog requested while it ran
    // must not be left pending, or it would kill the error reporting that comes next (the
    // inspector path runs JS after a startup failure).
    state->cancelPendingLimitTerminations();

    if (invocation->cpuExceeded() || elapsed >= OF_STARTUP_CPU_BUDGET) {
      limitErrorOrTime = ofStartupCpuLimitException();
      return;
    }
    // Not an error: the callers use this as the measured startup time (`workerd bench` reports it).
    limitErrorOrTime = elapsed;
  }

  KJ_DISALLOW_COPY_AND_MOVE(StartupJsScope);

 private:
  kj::Own<OfIsolateLimitState> state;
  kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime;
  kj::Duration start;
  kj::Own<OfInvocationLimitState> invocation;
  OfLimitWatchdog::Token token;
};

}  // namespace

kj::Own<void> OfIsolateLimitEnforcer::enterStartupScope(
    kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const {
  // Fail closed: a startup budget that cannot be measured must not silently run unbounded.
  KJ_IF_SOME(start, OfLimitWatchdog::currentThreadCpu()) {
    auto invocation = kj::atomicRefcounted<OfInvocationLimitState>(kj::atomicAddRef(*state));
    auto token = OfLimitWatchdog::instance().registerTurn(
        kj::atomicAddRef(*invocation), start, OF_STARTUP_CPU_BUDGET);
    if (token.valid) {
      return kj::heap<StartupJsScope>(
          kj::atomicAddRef(*state), limitErrorOrTime, start, kj::mv(invocation), token);
    }
  }

  auto e = ofStartupCpuLimitException();
  limitErrorOrTime = e.clone();
  kj::throwRecoverableException(kj::mv(e));
  KJ_UNREACHABLE;
}

kj::Own<void> OfIsolateLimitEnforcer::enterStartupJs(
    jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const {
  return enterStartupScope(limitErrorOrTime);
}

kj::Own<void> OfIsolateLimitEnforcer::enterStartupPython(
    jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>& limitErrorOrTime) const {
  return enterStartupScope(limitErrorOrTime);
}

kj::Own<void> OfIsolateLimitEnforcer::enterDynamicImportJs(
    jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const {
  return {};
}

kj::Own<void> OfIsolateLimitEnforcer::enterLoggingJs(
    jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const {
  return {};
}

kj::Own<void> OfIsolateLimitEnforcer::enterInspectorJs(
    jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const {
  return {};
}

bool OfIsolateLimitEnforcer::exitJs(jsg::Lock&) const {
  // Heap enforcement happens in getCreateParams() and the near-heap-limit callback. Nothing here
  // condemns the isolate permanently: the standalone server has no isolate replacement hook.
  return false;
}

bool OfIsolateLimitEnforcer::hasExcessivelyExceededHeapLimit() const {
  return state->hasExcessivelyExceededHeapLimit();
}

}  // namespace workerd
