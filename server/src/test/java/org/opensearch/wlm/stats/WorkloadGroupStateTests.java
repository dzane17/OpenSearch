/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm.stats;

import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.wlm.ResourceType;

import java.util.ArrayList;
import java.util.List;

public class WorkloadGroupStateTests extends OpenSearchTestCase {
    WorkloadGroupState workloadGroupState;

    public void testRandomWorkloadGroupsStateUpdates() {
        workloadGroupState = new WorkloadGroupState();
        List<Thread> updaterThreads = new ArrayList<>();

        for (int i = 0; i < 25; i++) {
            if (i % 5 == 0) {
                updaterThreads.add(new Thread(() -> { workloadGroupState.totalCompletions.inc(); }));
            } else if (i % 5 == 1) {
                updaterThreads.add(new Thread(() -> {
                    workloadGroupState.totalRejections.inc();
                    if (randomBoolean()) {
                        workloadGroupState.getResourceState().get(ResourceType.CPU).rejections.inc();
                    } else {
                        workloadGroupState.getResourceState().get(ResourceType.MEMORY).rejections.inc();
                    }
                }));
            } else if (i % 5 == 2) {
                updaterThreads.add(new Thread(() -> workloadGroupState.failures.inc()));
            } else if (i % 5 == 3) {
                updaterThreads.add(new Thread(() -> workloadGroupState.getResourceState().get(ResourceType.CPU).cancellations.inc()));
            } else {
                updaterThreads.add(new Thread(() -> workloadGroupState.getResourceState().get(ResourceType.MEMORY).cancellations.inc()));
            }

            if (i % 5 == 3 || i % 5 == 4) {
                updaterThreads.add(new Thread(() -> workloadGroupState.totalCancellations.inc()));
            }
        }

        // trigger the updates
        updaterThreads.forEach(Thread::start);
        // wait for updates to be finished
        updaterThreads.forEach(thread -> {
            try {
                thread.join();
            } catch (InterruptedException ignored) {

            }
        });

        assertEquals(5, workloadGroupState.getTotalCompletions());
        assertEquals(5, workloadGroupState.getTotalRejections());

        final long sumOfRejectionsDueToResourceTypes = workloadGroupState.getResourceState().get(ResourceType.CPU).rejections.count()
            + workloadGroupState.getResourceState().get(ResourceType.MEMORY).rejections.count();
        assertEquals(sumOfRejectionsDueToResourceTypes, workloadGroupState.getTotalRejections());

        assertEquals(5, workloadGroupState.getFailures());
        assertEquals(10, workloadGroupState.getTotalCancellations());
        assertEquals(5, workloadGroupState.getResourceState().get(ResourceType.CPU).cancellations.count());
        assertEquals(5, workloadGroupState.getResourceState().get(ResourceType.MEMORY).cancellations.count());
    }

    public void testRecordQueueExitAggregates() {
        WorkloadGroupState state = new WorkloadGroupState();
        assertEquals(0, state.getQueueWaitTimeMillis());
        assertEquals(0, state.getQueueCompletions());

        state.recordQueueExit(100);
        state.recordQueueExit(300);
        state.recordQueueExit(50);

        assertEquals("one per ended wait", 3, state.getQueueCompletions());
        assertEquals(450, state.getQueueWaitTimeMillis()); // sum
        assertEquals("an ended wait is not a queue rejection", 0, state.getQueueRejections());
    }

    public void testRecordQueueExitClampsNegative() {
        WorkloadGroupState state = new WorkloadGroupState();
        state.recordQueueExit(-5); // clock skew guard
        assertEquals(0, state.getQueueWaitTimeMillis());
        assertEquals("a clamped wait still ends one interval", 1, state.getQueueCompletions());
    }

    public void testEndedWaitsYieldTheMeanWait() {
        // Each ended wait counts once in queue.completions and adds its time to the sum, so the mean wait of the requests
        // that left the queue is queue.wait_time_in_millis / queue.completions.
        WorkloadGroupState state = new WorkloadGroupState();
        int ended = randomIntBetween(1, 50);
        long expectedSum = 0;
        for (int i = 0; i < ended; i++) {
            long wait = randomIntBetween(0, 1000);
            expectedSum += wait;
            state.recordQueueExit(wait);
        }
        assertEquals(ended, state.getQueueCompletions());
        assertEquals(expectedSum, state.getQueueWaitTimeMillis());
    }

}
