/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.common.lease.Releasable;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;

import java.util.function.BooleanSupplier;

import static org.opensearch.action.search.SearchAdmission.NOOP_PERMIT;

/**
 * Charges a search or scroll page against its workload group's throttle ({@link WorkloadGroupService#acquireThrottlePermit}).
 *
 * @opensearch.internal
 */
final class ThrottleAdmissionPolicy implements WorkloadGroupAdmissionPolicy {

    private final WorkloadGroupService workloadGroupService;
    private final TaskManager taskManager;
    private final WorkloadGroupAdmissionPolicy resourceLimits;

    /**
     * @param resourceLimits the resource-limit policy that runs before this one, run again for a request that waited in
     *                       the queue (see {@link #recheckResourceLimits})
     */
    ThrottleAdmissionPolicy(
        WorkloadGroupService workloadGroupService,
        TaskManager taskManager,
        WorkloadGroupAdmissionPolicy resourceLimits
    ) {
        this.workloadGroupService = workloadGroupService;
        this.taskManager = taskManager;
        this.resourceLimits = resourceLimits;
    }

    @Override
    public boolean isActive() {
        return workloadGroupService.isThrottlingActive();
    }

    /** Applies to searches and scroll pages in a group that configures throttling. */
    @Override
    public boolean appliesTo(WorkloadGroupTask task, ActionRequest request) {
        return workloadGroupService.configuresThrottling(task.getWorkloadGroupId());
    }

    @Override
    public void admit(WorkloadGroupTask task, ActionRequest request, ActionListener<Releasable> listener) {
        // acquireThrottlePermit delivers null when it charged nothing, so pass NOOP_PERMIT on instead.
        final ActionListener<Releasable> permitListener = ActionListener.delegateFailure(listener, (l, permit) -> {
            final Releasable admitted = permit == null ? NOOP_PERMIT : permit;
            if (task.hasWaitedInQueue()) {
                recheckResourceLimits(task, request, admitted, l);
            } else {
                l.onResponse(admitted);
            }
        });
        // A scroll page is never a nested search, so it never inherits a parent's charge.
        final BooleanSupplier parentAlreadyCounted = request instanceof SearchScrollRequest
            ? () -> false
            : () -> parentAlreadyCounted(task);
        workloadGroupService.acquireThrottlePermit(task, parentAlreadyCounted, permitListener);
    }

    /**
     * A request that waited in the queue passed the resource-limit check when it arrived, possibly long before it runs.
     * Checks it again, so it gets the rejection a request arriving now would get. A rejection closes its permit, which
     * frees the slot for the next waiter, and that one is checked the same way. Accepted, so a resource-limit breach turns
     * the whole backlog into rejections at once.
     */
    private void recheckResourceLimits(
        WorkloadGroupTask task,
        ActionRequest request,
        Releasable permit,
        ActionListener<Releasable> listener
    ) {
        boolean applies;
        try {
            applies = resourceLimits.isActive() && resourceLimits.appliesTo(task, request);
        } catch (Exception e) {
            // Fail open, like the first check.
            applies = false;
        }
        if (applies == false) {
            listener.onResponse(permit);
            return;
        }
        resourceLimits.admit(task, request, new ActionListener<>() {
            @Override
            public void onResponse(Releasable ignored) {
                listener.onResponse(permit);
            }

            @Override
            public void onFailure(Exception e) {
                permit.close();
                listener.onFailure(e);
            }
        });
    }

    /**
     * Whether this request's parent task is already counted against a throttle bucket, so admission charges it
     * nothing (see {@link WorkloadGroupService#acquireThrottlePermit}); a nested coordinator search issued during rewrite
     * would otherwise make the request compete with itself. Only the immediate, local parent is inspected: the rewrite
     * client is the only thing that parents a counted coordinator search, and {@code TransportSearchAction} parents rewrite
     * searches on a task only when that task is counted, so a counted ancestor is always the immediate parent. Non-search
     * parents (an {@code _msearch} task, a reindex task) never carry the flag, so their child searches are each charged, as
     * intended. Remote parents are skipped (see {@link TaskManager#getLocalTask(TaskId)}).
     */
    private boolean parentAlreadyCounted(final Task task) {
        return taskManager.getLocalTask(task.getParentTaskId()) instanceof WorkloadGroupTask parent && parent.isThrottleCounted();
    }
}
