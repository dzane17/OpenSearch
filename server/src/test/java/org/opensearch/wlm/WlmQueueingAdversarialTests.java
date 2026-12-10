/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.search.SearchTask;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.stats.WorkloadGroupState;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.mockito.Mockito;

import static org.mockito.Mockito.when;

/** Adversarial probes of the PENDING_ACQUIRE -> WAITING state machine and exact-entry acquire outcomes. */
public class WlmQueueingAdversarialTests extends OpenSearchTestCase {

    private ThreadPool threadPool;
    private WorkloadGroupsStateAccessor stateAccessor;
    private WorkloadGroupQueueService service;

    private static final String GROUP = "g1";
    private static final String BUCKET = "g1:group";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        stateAccessor = new WorkloadGroupsStateAccessor();
        stateAccessor.addNewWorkloadGroup(GROUP);
        service = new WorkloadGroupQueueService(threadPool, stateAccessor);
    }

    @Override
    public void tearDown() throws Exception {
        threadPool.shutdown();
        super.tearDown();
    }

    private static SearchTask task() {
        return new SearchTask(randomNonNegativeLong(), "", "", () -> "", null, null);
    }

    private WorkloadGroupQueueService directExecutorService() {
        ThreadPool pool = Mockito.mock(ThreadPool.class);
        when(pool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        // Direct GENERIC executor: any (erroneous) eviction or admission completes inline, so negative assertions are deterministic.
        when(pool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        return new WorkloadGroupQueueService(pool, stateAccessor);
    }

    private static OpenSearchRejectedExecutionException throttle429() {
        return new OpenSearchRejectedExecutionException("Request throttled: test.");
    }

    // Runs a and b on two threads released together. The thread that reaches the barrier last usually runs first, so the
    // start order alternates with iter to exercise both orders.
    private static void race(int iter, Runnable a, Runnable b) throws InterruptedException {
        CyclicBarrier barrier = new CyclicBarrier(2);
        Thread threadA = new Thread(() -> awaitThenRun(barrier, a));
        Thread threadB = new Thread(() -> awaitThenRun(barrier, b));
        Thread startedFirst = iter % 2 == 0 ? threadA : threadB;
        startedFirst.start();
        (startedFirst == threadA ? threadB : threadA).start();
        threadA.join();
        threadB.join();
    }

    private static void awaitThenRun(CyclicBarrier barrier, Runnable runnable) {
        try {
            barrier.await();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        runnable.run();
    }

    /**
     * A granted result raced by a search-pool rejection result for the same token must complete exactly once. The
     * rejection path claims the exact entry and, only if it won, completes the listener with its 429 (as
     * WorkloadGroupService does).
     */
    public void testExactAdmitAndRejectRaceCompletesExactlyOnce() throws Exception {
        for (int iter = 0; iter < 200; iter++) {
            WorkloadGroupQueueService svc = new WorkloadGroupQueueService(threadPool, stateAccessor);
            AtomicInteger admits = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();
            CountDownLatch done = new CountDownLatch(1);

            WorkloadGroupQueue.QueuedRequest pending = svc.tryRegisterPendingAcquire(GROUP, BUCKET, task(), ActionListener.wrap(p -> {
                admits.incrementAndGet();
                done.countDown();
            }, e -> {
                failures.incrementAndGet();
                done.countDown();
            }));
            assertNotNull(pending);

            AtomicReference<Boolean> admitResult = new AtomicReference<>();
            AtomicReference<Boolean> rejectResult = new AtomicReference<>();
            race(iter, () -> admitResult.set(svc.admitPendingAcquire(pending, () -> {})), () -> {
                boolean claimed = svc.claimPendingAcquire(pending);
                if (claimed) {
                    pending.listener().onFailure(throttle429());
                }
                rejectResult.set(claimed);
            });

            assertTrue("listener must be completed", done.await(10, TimeUnit.SECONDS));
            assertEquals("iter " + iter + ": exactly one completion", 1, admits.get() + failures.get());
            assertTrue("iter " + iter + ": exactly one of admit/reject must claim the request", admitResult.get() ^ rejectResult.get());
            assertEquals("iter " + iter + ": retained queue must be empty", 0, svc.retainedDepth(GROUP));
        }
    }

    /**
     * Owner-push can race the original denial response. Either the grant claims PENDING_ACQUIRE first and the denial is
     * a no-op, or the denial transitions to WAITING first and the grant completes that wait. Both orders are safe.
     */
    public void testPushedGrantAndDenialTransitionRaceCompletesExactlyOnce() throws Exception {
        for (int iter = 0; iter < 200; iter++) {
            WorkloadGroupQueueService svc = new WorkloadGroupQueueService(threadPool, stateAccessor);
            AtomicInteger admits = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();
            CountDownLatch completed = new CountDownLatch(1);
            WorkloadGroupQueue.QueuedRequest pending = svc.tryRegisterPendingAcquire(GROUP, BUCKET, task(), ActionListener.wrap(p -> {
                admits.incrementAndGet();
                completed.countDown();
            }, e -> {
                failures.incrementAndGet();
                completed.countDown();
            }));
            assertNotNull(pending);

            AtomicReference<Boolean> grantClaimed = new AtomicReference<>();
            AtomicReference<WorkloadGroupQueue.WaitingTransition> denialResult = new AtomicReference<>();
            race(
                iter,
                () -> grantClaimed.set(svc.admitWithPermit(BUCKET, () -> {}).isPresent()),
                () -> denialResult.set(svc.transitionPendingAcquireToWaiting(pending, 1))
            );

            assertTrue(completed.await(10, TimeUnit.SECONDS));
            assertTrue(grantClaimed.get());
            assertTrue(
                denialResult.get() == WorkloadGroupQueue.WaitingTransition.WAITING
                    || denialResult.get() == WorkloadGroupQueue.WaitingTransition.REQUEST_GONE
            );
            assertEquals(1, admits.get());
            assertEquals(0, failures.get());
            assertEquals(0, svc.retainedDepth(GROUP));
        }
    }

    /** Cancellation removes a pending token, and every delayed acquire outcome becomes a harmless no-op. */
    public void testCancellationBeforeAcquireResultCompletesExactlyOnce() throws Exception {
        WorkloadGroupQueueService svc = directExecutorService();
        SearchTask t = task();
        AtomicInteger completions = new AtomicInteger();
        CountDownLatch completed = new CountDownLatch(1);
        WorkloadGroupQueue.QueuedRequest pending = svc.tryRegisterPendingAcquire(GROUP, BUCKET, t, ActionListener.wrap(p -> {
            completions.incrementAndGet();
            completed.countDown();
        }, e -> {
            completions.incrementAndGet();
            completed.countDown();
        }));
        assertNotNull(pending);

        t.cancel("client gone");
        assertTrue(completed.await(10, TimeUnit.SECONDS));
        assertEquals(1, completions.get());
        assertEquals(0, svc.retainedDepth(GROUP));

        assertFalse(svc.admitPendingAcquire(pending, () -> {}));
        assertFalse(svc.claimPendingAcquire(pending));
        assertEquals(WorkloadGroupQueue.WaitingTransition.REQUEST_GONE, svc.transitionPendingAcquireToWaiting(pending, 1));
        assertEquals(1, completions.get());
    }

    /** A claimed entry no longer belongs to the queue: a later cancellation must not complete it a second time. */
    public void testClaimedPendingIsNotFailedAgainByCancellation() throws Exception {
        WorkloadGroupQueueService svc = directExecutorService();
        SearchTask t = task();
        AtomicInteger failures = new AtomicInteger();
        WorkloadGroupQueue.QueuedRequest pending = svc.tryRegisterPendingAcquire(
            GROUP,
            BUCKET,
            t,
            ActionListener.wrap(p -> {}, e -> failures.incrementAndGet())
        );
        assertNotNull(pending);
        assertTrue(svc.claimPendingAcquire(pending));
        t.cancel("client gone after the claim");
        assertEquals("a claimed entry is not failed by a later cancellation", 0, failures.get());
        assertEquals(0, svc.retainedDepth(GROUP));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // queue.completions / queue-wait accounting
    // ---------------------------------------------------------------------------------------------------------------

    /** A provisional request claimed back (on a search-pool rejection) is neither counted as queued nor records a wait. */
    public void testClaimPendingDoesNotCountQueued() {
        WorkloadGroupQueue.QueuedRequest pending = service.tryRegisterPendingAcquire(
            GROUP,
            BUCKET,
            task(),
            ActionListener.wrap(p -> {}, e -> {})
        );
        assertNotNull(pending);
        assertTrue(service.claimPendingAcquire(pending));
        assertEquals(
            "a request refused outright never waited, so it must not complete a wait",
            0,
            stateAccessor.getWorkloadGroupState(GROUP).getQueueCompletions()
        );
        assertEquals("and it must not record a queue wait either", 0, stateAccessor.getWorkloadGroupState(GROUP).getQueueWaitTimeMillis());
    }

    // A mocked pool whose GENERIC executor runs inline and whose precise clock advances 1ms on every read. An ended wait
    // reads it exactly twice, when the request enters WAITING and when it leaves, and nothing else reads it in between, so
    // a wait recorded once sums to exactly 1ms; recording it twice would add at least another 1ms.
    private static ThreadPool advancingClockPool() {
        ThreadPool pool = Mockito.mock(ThreadPool.class);
        when(pool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(pool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        AtomicLong clock = new AtomicLong();
        when(pool.preciseRelativeTimeInNanos()).thenAnswer(invocation -> clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1)));
        return pool;
    }

    /**
     * A cancellation racing a pushed grant for the same WAITING request ends that wait exactly once: whichever removes the
     * entry records its wait and counts it once in queue.completions.
     */
    public void testCancellationRacingAdmissionRecordsTheWaitExactlyOnce() throws Exception {
        ThreadPool pool = advancingClockPool();
        for (int iter = 0; iter < 200; iter++) {
            WorkloadGroupsStateAccessor accessor = new WorkloadGroupsStateAccessor();
            accessor.addNewWorkloadGroup(GROUP);
            WorkloadGroupQueueService svc = new WorkloadGroupQueueService(pool, accessor);
            SearchTask t = task();
            AtomicInteger completions = new AtomicInteger();
            assertTrue(
                svc.tryEnqueue(
                    GROUP,
                    BUCKET,
                    t,
                    1,
                    ActionListener.wrap(p -> completions.incrementAndGet(), e -> completions.incrementAndGet())
                )
            );

            race(iter, () -> svc.admitWithPermit(BUCKET, () -> {}), () -> t.cancel("client gone"));

            WorkloadGroupState state = accessor.getWorkloadGroupState(GROUP);
            assertEquals("iter " + iter + ": exactly one completion", 1, completions.get());
            assertEquals("iter " + iter + ": the queue is empty", 0, svc.retainedDepth(GROUP));
            assertEquals("iter " + iter + ": one wait ended", 1, state.getQueueCompletions());
            assertEquals("iter " + iter + ": its wait is recorded exactly once", 1, state.getQueueWaitTimeMillis());
        }
    }

    /**
     * A cancellation racing the denial that moves a PENDING_ACQUIRE request to WAITING records a wait only if one began.
     * Either the cancellation wins and the request fails without ending or recording a wait, or it enters WAITING and its
     * eviction then ends and records that wait once.
     */
    public void testCancellationRacingTheWaitingTransitionRecordsAWaitOnlyIfOneBegan() throws Exception {
        ThreadPool pool = advancingClockPool();
        for (int iter = 0; iter < 200; iter++) {
            WorkloadGroupsStateAccessor accessor = new WorkloadGroupsStateAccessor();
            accessor.addNewWorkloadGroup(GROUP);
            WorkloadGroupQueueService svc = new WorkloadGroupQueueService(pool, accessor);
            SearchTask t = task();
            AtomicInteger completions = new AtomicInteger();
            WorkloadGroupQueue.QueuedRequest pending = svc.tryRegisterPendingAcquire(
                GROUP,
                BUCKET,
                t,
                ActionListener.wrap(p -> completions.incrementAndGet(), e -> completions.incrementAndGet())
            );
            assertNotNull(pending);

            AtomicReference<WorkloadGroupQueue.WaitingTransition> transition = new AtomicReference<>();
            race(iter, () -> transition.set(svc.transitionPendingAcquireToWaiting(pending, 1)), () -> t.cancel("client gone"));

            WorkloadGroupState state = accessor.getWorkloadGroupState(GROUP);
            assertEquals("iter " + iter + ": exactly one completion", 1, completions.get());
            assertEquals("iter " + iter + ": the queue is empty", 0, svc.retainedDepth(GROUP));
            if (transition.get() == WorkloadGroupQueue.WaitingTransition.WAITING) {
                assertEquals("iter " + iter + ": it entered WAITING, so its eviction ends one wait", 1, state.getQueueCompletions());
                assertEquals("iter " + iter + ": and records its wait exactly once", 1, state.getQueueWaitTimeMillis());
            } else {
                assertEquals("iter " + iter, WorkloadGroupQueue.WaitingTransition.REQUEST_GONE, transition.get());
                assertEquals("iter " + iter + ": evicted before it waited, so no wait ended", 0, state.getQueueCompletions());
                assertEquals("iter " + iter + ": and no wait is recorded", 0, state.getQueueWaitTimeMillis());
            }
        }
    }
}
