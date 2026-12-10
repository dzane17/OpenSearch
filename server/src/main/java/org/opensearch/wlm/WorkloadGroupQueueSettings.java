/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.Version;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;

import java.util.Map;

/**
 * Keys of the workload group {@code queue} object, a nested {@link Settings} bag alongside {@code throttling}.
 * <p>
 * {@code size_per_bucket} is the maximum number of throttle-denied requests that wait per throttle bucket on each
 * coordinator. {@code 0} disables queueing, and MONITOR groups never queue. A fixed per-group ceiling
 * ({@link #MAX_GROUP_QUEUE_DEPTH}) bounds all retained requests of a group on one coordinator.
 * <p>
 * There is no queue timeout, since legitimate wait grows with backlog and any fixed timeout would cancel healthy requests
 * under a large slow burst. A waiting request leaves when admitted or when its task is cancelled. A search is cancelled on
 * client disconnect or by its {@code cancel_after_time_interval}, and a scroll page only through the tasks API.
 * <p>
 * Shared-tier queueing needs every node on or after {@link #MIN_SUPPORTED_VERSION}. Node-tier queueing works in any
 * cluster.
 */
@ExperimentalApi
public class WorkloadGroupQueueSettings {

    /**
     * First version with request queueing and its formats, which are queue config in workload group metadata and in
     * create/update requests, and queue stats. Later than {@link WorkloadGroupThrottleSettings#MIN_SUPPORTED_VERSION},
     * since 3.10 shipped throttling without them.
     */
    public static final Version MIN_SUPPORTED_VERSION = Version.V_3_11_0;

    /** Default per-bucket queue depth: {@code 0} disables queueing (over-limit requests are rejected immediately). */
    public static final int DEFAULT_SIZE_PER_BUCKET = 0;

    /** Fixed ceiling on the retained requests of one group across all its buckets on one coordinator. */
    public static final int MAX_GROUP_QUEUE_DEPTH = 1_000;

    /** Upper bound of {@link #SIZE_PER_BUCKET}, equal to the group ceiling, which no bucket can exceed. */
    public static final int MAX_SIZE_PER_BUCKET = MAX_GROUP_QUEUE_DEPTH;

    /** Per-coordinator bounded queue depth per throttle bucket. {@code 0} = queueing disabled. */
    public static final Setting<Integer> SIZE_PER_BUCKET = Setting.intSetting(
        "size_per_bucket",
        DEFAULT_SIZE_PER_BUCKET,
        0,
        MAX_SIZE_PER_BUCKET
    );

    private static final Map<String, Setting<?>> REGISTERED_SETTINGS = Map.of(SIZE_PER_BUCKET.getKey(), SIZE_PER_BUCKET);

    private WorkloadGroupQueueSettings() {
        throw new UnsupportedOperationException("Utility class");
    }

    /**
     * Per-key validation: every key must be registered and {@code size_per_bucket} must be a non-negative integer no
     * greater than {@link #MAX_SIZE_PER_BUCKET}. Safe to run on a partial fragment from an update request.
     * {@code size_per_bucket} is currently the only queue key, so there are no cross-field rules and
     * therefore no merged-config validator (unlike {@link WorkloadGroupThrottleSettings}, which has real cross-field rules).
     *
     * @param queue the queue settings to validate
     * @throws IllegalArgumentException if any key is unknown or {@code size_per_bucket} is invalid
     */
    public static void validate(Settings queue) {
        if (queue == null) {
            return;
        }
        for (String key : queue.keySet()) {
            String value = queue.get(key);
            if (REGISTERED_SETTINGS.containsKey(key) == false) {
                throw new IllegalArgumentException("Unknown queue setting: " + key);
            }
            // null value means "clear this key" — skip value validation
            if (value == null) {
                continue;
            }
            if (SIZE_PER_BUCKET.getKey().equals(key)) {
                validateSizePerBucket(value);
            }
        }
    }

    // Intentional: repeats SIZE_PER_BUCKET's [0, MAX_SIZE_PER_BUCKET] bounds so the error names queue.size_per_bucket, not
    // the bare Setting key.
    private static void validateSizePerBucket(String value) {
        final int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("queue.size_per_bucket must be an integer but was '" + value + "'");
        }
        if (parsed < 0) {
            throw new IllegalArgumentException("queue.size_per_bucket must be non-negative but was " + parsed);
        }
        if (parsed > MAX_SIZE_PER_BUCKET) {
            throw new IllegalArgumentException("queue.size_per_bucket must not exceed " + MAX_SIZE_PER_BUCKET + " but was " + parsed);
        }
    }

}
