// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "of-limits.h"

#include <workerd/util/exception.h>

#include <kj/async.h>
#include <kj/test.h>

namespace workerd {
namespace {

KJ_TEST("of limits: zero means unlimited") {
  OfWorkerLimits none;
  KJ_EXPECT(!none.any());
  KJ_EXPECT(!none.hasInvocationLimits());

  KJ_EXPECT(OfWorkerLimits{.cpuMs = 5}.hasInvocationLimits());
  KJ_EXPECT(OfWorkerLimits{.subRequests = 5}.hasInvocationLimits());
  KJ_EXPECT(OfWorkerLimits{.outboundConnections = 5}.hasInvocationLimits());
  KJ_EXPECT(OfWorkerLimits{.outboundConnections = 5}.any());
}

KJ_TEST("of limits: nested limits take the lower of the two") {
  // A set dimension wins over 0 (unlimited); otherwise the smaller one wins.
  auto withConnections = OfWorkerLimits{.outboundConnections = 6};
  KJ_EXPECT(ofLowerOf(OfWorkerLimits{}, withConnections).outboundConnections == 6);
  KJ_EXPECT(ofLowerOf(withConnections, OfWorkerLimits{}).outboundConnections == 6);
  KJ_EXPECT(ofLowerOf(withConnections, OfWorkerLimits{.outboundConnections = 4})
                .outboundConnections == 4);
  KJ_EXPECT(ofLowerOf(OfWorkerLimits{.outboundConnections = 4}, withConnections)
                .outboundConnections == 4);
}

KJ_TEST("of limits: subrequest budget") {
  auto isolateState = kj::atomicRefcounted<OfIsolateLimitState>();
  auto enforcer = kj::refcounted<OfLimitEnforcer>(
      OfWorkerLimits{.subRequests = 2}, kj::atomicAddRef(*isolateState));

  enforcer->newSubrequest(false);
  // In-house calls (KV, R2, actor storage) are exempt and are not counted.
  enforcer->newSubrequest(true);
  enforcer->newSubrequest(true);
  enforcer->newSubrequest(false);
  KJ_EXPECT_THROW_MESSAGE("Too many subrequests.", enforcer->newSubrequest(false));
}

KJ_TEST("of limits: no subrequest budget means no counting") {
  auto isolateState = kj::atomicRefcounted<OfIsolateLimitState>();
  auto enforcer = kj::refcounted<OfLimitEnforcer>(OfWorkerLimits{}, kj::atomicAddRef(*isolateState));
  for (uint i = 0; i < 1000; ++i) {
    enforcer->newSubrequest(false);
  }
}

KJ_TEST("of limits: cpu violation maps to EXCEEDED_CPU") {
  auto isolateState = kj::atomicRefcounted<OfIsolateLimitState>();
  auto invocation = kj::atomicRefcounted<OfInvocationLimitState>(kj::atomicAddRef(*isolateState));

  KJ_EXPECT(invocation->getLimitsExceeded() == kj::none);
  KJ_EXPECT(invocation->getException() == kj::none);

  // `false`: nothing is running JS, so no V8 termination is requested.
  invocation->markCpuExceeded(false);

  KJ_IF_SOME(outcome, invocation->getLimitsExceeded()) {
    KJ_EXPECT(outcome == EventOutcome::EXCEEDED_CPU);
  } else {
    KJ_FAIL_EXPECT("expected an exceeded limit");
  }

  KJ_IF_SOME(e, invocation->getException()) {
    KJ_EXPECT(e.getDescription().contains("Worker exceeded CPU time limit"));
    KJ_EXPECT(e.getDetail(CPU_LIMIT_DETAIL_ID) != kj::none);
  } else {
    KJ_FAIL_EXPECT("expected a limit exception");
  }
}

KJ_TEST("of limits: actor top-up starts a new budget") {
  auto isolateState = kj::atomicRefcounted<OfIsolateLimitState>();
  auto enforcer =
      kj::refcounted<OfLimitEnforcer>(OfWorkerLimits{.subRequests = 1}, kj::atomicAddRef(*isolateState));
  enforcer->newSubrequest(false);
  enforcer->topUpActor();
  enforcer->newSubrequest(false);
}

KJ_TEST("of limits: startup budget is Cloudflare's one second") {
  // Fixed by design: this mirrors the platform limit rather than the Worker's own configuration.
  KJ_EXPECT(OF_STARTUP_CPU_BUDGET == 1000 * kj::MILLISECONDS);
  // Python startup boots Pyodide first, so it runs under its own, wider runaway guard.
  KJ_EXPECT(OF_PYTHON_STARTUP_CPU_BUDGET > OF_STARTUP_CPU_BUDGET);
}

KJ_TEST("of limits: startup violation maps to EXCEEDED_CPU") {
  auto e = ofStartupCpuLimitException();
  KJ_EXPECT(e.getDescription().contains("Script startup exceeded CPU time limit"));
  // The detail id is what turns the failure into Cloudflare's exceeded-CPU outcome (1102) where
  // the platform reports it, exactly as for a per-invocation overrun.
  KJ_EXPECT(e.getDetail(CPU_LIMIT_DETAIL_ID) != kj::none);
}

KJ_TEST("of limits: limit terminations are counted and consumed") {
  auto isolateState = kj::atomicRefcounted<OfIsolateLimitState>();
  KJ_EXPECT(!isolateState->hasPendingLimitTermination());
  KJ_EXPECT(!isolateState->consumeLimitTermination());

  isolateState->noteLimitTermination();
  isolateState->noteLimitTermination();
  KJ_EXPECT(isolateState->hasPendingLimitTermination());

  KJ_EXPECT(isolateState->consumeLimitTermination());
  KJ_EXPECT(isolateState->consumeLimitTermination());
  KJ_EXPECT(!isolateState->consumeLimitTermination());
}

KJ_TEST("of limits: connections past the limit wait for a free slot") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);

  auto slots = kj::atomicRefcounted<OfOutboundConnections>(2);

  // The first two acquisitions are served immediately, up to the limit.
  auto first = slots->acquire().wait(ws);
  auto second = slots->acquire().wait(ws);

  auto third = slots->acquire();
  KJ_EXPECT(!third.poll(ws));

  // Releasing one connection hands its slot to the waiting request instead of dropping it.
  second = nullptr;
  KJ_EXPECT(third.poll(ws));
  auto thirdLease = third.wait(ws);

  KJ_EXPECT(first.get() != nullptr);
  KJ_EXPECT(thirdLease.get() != nullptr);
}

KJ_TEST("of limits: queued connections are served in arrival order") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);

  auto slots = kj::atomicRefcounted<OfOutboundConnections>(1);
  auto first = slots->acquire().wait(ws);

  auto second = slots->acquire();
  auto third = slots->acquire();
  KJ_EXPECT(!second.poll(ws));
  KJ_EXPECT(!third.poll(ws));

  first = nullptr;
  KJ_EXPECT(second.poll(ws));
  // The slot went to the oldest waiter, not to both.
  KJ_EXPECT(!third.poll(ws));

  auto secondLease = second.wait(ws);
  secondLease = nullptr;
  KJ_EXPECT(third.poll(ws));
  auto thirdLease = third.wait(ws);
  KJ_EXPECT(thirdLease.get() != nullptr);
}

KJ_TEST("of limits: a cancelled queued connection gives up its place") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);

  auto slots = kj::atomicRefcounted<OfOutboundConnections>(1);
  auto held = slots->acquire().wait(ws);

  {
    // Queued, then dropped before a slot was free: the request is gone, so it must not keep a
    // place in line (a slot handed to it would never be released).
    auto abandoned = slots->acquire();
    KJ_EXPECT(!abandoned.poll(ws));
  }

  auto next = slots->acquire();
  KJ_EXPECT(!next.poll(ws));

  held = nullptr;
  KJ_EXPECT(next.poll(ws));
  auto nextLease = next.wait(ws);
  KJ_EXPECT(nextLease.get() != nullptr);
}

KJ_TEST("of limits: only external subrequests take a connection slot") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);

  auto isolateState = kj::atomicRefcounted<OfIsolateLimitState>();

  // Without the dimension the enforcer never limits concurrency.
  auto unlimited =
      kj::refcounted<OfLimitEnforcer>(OfWorkerLimits{}, kj::atomicAddRef(*isolateState));
  KJ_EXPECT(unlimited->newOutboundConnection(false) == kj::none);

  auto limited = kj::refcounted<OfLimitEnforcer>(
      OfWorkerLimits{.outboundConnections = 1}, kj::atomicAddRef(*isolateState));
  // In-house calls (KV, R2, actor storage, ...) open no outbound connection.
  KJ_EXPECT(limited->newOutboundConnection(true) == kj::none);

  auto firstSlot = limited->newOutboundConnection(false);
  KJ_IF_SOME(promise, firstSlot) {
    auto lease = promise.wait(ws);
    KJ_EXPECT(lease.get() != nullptr);
    // The single slot is taken now, so the next external subrequest has to queue.
    auto secondSlot = limited->newOutboundConnection(false);
    KJ_IF_SOME(queued, secondSlot) {
      KJ_EXPECT(!queued.poll(ws));
    } else {
      KJ_FAIL_EXPECT("expected a queued connection slot");
    }
  } else {
    KJ_FAIL_EXPECT("expected a connection slot");
  }
}

}  // namespace
}  // namespace workerd
