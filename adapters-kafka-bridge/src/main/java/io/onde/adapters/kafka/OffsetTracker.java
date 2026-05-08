/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Onde commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package io.onde.adapters.kafka;

import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Tracks the mapping between Onde HLC stamps and Kafka offsets so the pipeline can commit upstream
 * offsets only for events whose {@code .owp} files are durably written.
 *
 * <p>Workflow:
 *
 * <ol>
 *   <li>{@link KafkaEventSource} polls a record and calls {@link #observe} with the record's
 *       topic-partition + offset.
 *   <li>The pipeline assigns an HLC to the event and calls {@link #stampHlc} with that HLC and the
 *       same source position.
 *   <li>After a {@code .owp} file is durably written, the pipeline calls {@link
 *       KafkaEventSource#commitDurable(long)} with the highest HLC inside the file. {@code
 *       commitDurable} reads {@link #offsetsUpTo(long)} and commits.
 * </ol>
 *
 * <p>Thread-safety: all methods are synchronized. The expected caller pattern is
 * single-poller-thread + occasional commit-thread, which is well within what synchronized achieves.
 */
final class OffsetTracker {

    private final Map<TopicPartition, NavigableMap<Long, Long>> hlcToOffset = new HashMap<>();
    private final Map<String, TopicPartition> sourcePositionToTp = new HashMap<>();
    private final Map<String, Long> sourcePositionToOffset = new HashMap<>();

    /**
     * Record that we observed an event at {@code (tp, offset)}. Called by the Kafka poller before
     * it builds the {@link io.onde.witness.core.RawEvent}.
     */
    synchronized void observe(TopicPartition tp, long offset, String sourcePosition) {
        sourcePositionToTp.put(sourcePosition, tp);
        sourcePositionToOffset.put(sourcePosition, offset);
    }

    /**
     * Record the HLC the pipeline assigned to a previously-observed source position. Called by the
     * pipeline after it stamps the event.
     */
    synchronized void stampHlc(String sourcePosition, long hlc) {
        TopicPartition tp = sourcePositionToTp.remove(sourcePosition);
        Long offset = sourcePositionToOffset.remove(sourcePosition);
        if (tp == null || offset == null) {
            return; // Stamp without prior observe: ignore (shouldn't happen).
        }
        hlcToOffset.computeIfAbsent(tp, k -> new TreeMap<>()).put(hlc, offset);
    }

    /**
     * Compute the per-partition offsets to commit so that every event with HLC ≤ {@code upToHlc} is
     * acknowledged. Removes the consumed entries so subsequent calls return only newer commits.
     *
     * <p>Per Kafka semantics, the committed offset is "the next offset to consume", so we add 1 to
     * each partition's max committed offset.
     */
    synchronized Map<TopicPartition, OffsetAndMetadata> offsetsUpTo(long upToHlc) {
        Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
        for (var entry : hlcToOffset.entrySet()) {
            TopicPartition tp = entry.getKey();
            NavigableMap<Long, Long> hlcs = entry.getValue();
            NavigableMap<Long, Long> head = hlcs.headMap(upToHlc, /* inclusive= */ true);
            if (head.isEmpty()) {
                continue;
            }
            long maxOffset = head.values().stream().mapToLong(Long::longValue).max().orElseThrow();
            commits.put(tp, new OffsetAndMetadata(maxOffset + 1));
            head.clear();
        }
        return commits;
    }

    /** Visible for tests: how many source positions are observed but not yet HLC-stamped. */
    synchronized int pendingObservationCount() {
        return sourcePositionToTp.size();
    }

    /** Visible for tests: how many HLC stamps are awaiting commit. */
    synchronized int pendingCommitCount() {
        return hlcToOffset.values().stream().mapToInt(Map::size).sum();
    }
}
