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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link OffsetTracker}. */
class OffsetTrackerTest {

    private final TopicPartition tp0 = new TopicPartition("payments", 0);
    private final TopicPartition tp1 = new TopicPartition("payments", 1);

    @Test
    void observeWithoutHlcKeepsCommitsEmpty() {
        OffsetTracker tracker = new OffsetTracker();
        tracker.observe(tp0, 100L, "payments:0:100");
        assertThat(tracker.pendingObservationCount()).isEqualTo(1);
        assertThat(tracker.pendingCommitCount()).isZero();
        assertThat(tracker.offsetsUpTo(Long.MAX_VALUE)).isEmpty();
    }

    @Test
    void observeThenStampHlcMakesItCommittable() {
        OffsetTracker tracker = new OffsetTracker();
        tracker.observe(tp0, 100L, "payments:0:100");
        tracker.stampHlc("payments:0:100", 1_000L);

        assertThat(tracker.pendingObservationCount()).isZero();
        assertThat(tracker.pendingCommitCount()).isEqualTo(1);

        Map<TopicPartition, OffsetAndMetadata> commits = tracker.offsetsUpTo(2_000L);
        assertThat(commits).containsExactly(Map.entry(tp0, new OffsetAndMetadata(101L)));
        // Subsequent call reflects no new commits.
        assertThat(tracker.offsetsUpTo(2_000L)).isEmpty();
    }

    @Test
    void offsetsUpToOnlyReturnsHlcsAtOrBelowBound() {
        OffsetTracker tracker = new OffsetTracker();
        tracker.observe(tp0, 10L, "p:0:10");
        tracker.observe(tp0, 11L, "p:0:11");
        tracker.observe(tp0, 12L, "p:0:12");
        tracker.stampHlc("p:0:10", 100L);
        tracker.stampHlc("p:0:11", 200L);
        tracker.stampHlc("p:0:12", 300L);

        Map<TopicPartition, OffsetAndMetadata> firstBatch = tracker.offsetsUpTo(200L);
        assertThat(firstBatch).containsExactly(Map.entry(tp0, new OffsetAndMetadata(12L)));

        Map<TopicPartition, OffsetAndMetadata> secondBatch = tracker.offsetsUpTo(300L);
        assertThat(secondBatch).containsExactly(Map.entry(tp0, new OffsetAndMetadata(13L)));
    }

    @Test
    void multiplePartitionsCommitIndependently() {
        OffsetTracker tracker = new OffsetTracker();
        tracker.observe(tp0, 50L, "p:0:50");
        tracker.observe(tp1, 75L, "p:1:75");
        tracker.stampHlc("p:0:50", 100L);
        tracker.stampHlc("p:1:75", 200L);

        Map<TopicPartition, OffsetAndMetadata> commits = tracker.offsetsUpTo(150L);
        assertThat(commits).hasSize(1).containsKey(tp0);

        Map<TopicPartition, OffsetAndMetadata> later = tracker.offsetsUpTo(200L);
        assertThat(later).hasSize(1).containsKey(tp1);
    }

    @Test
    void stampWithoutObserveIsNoOp() {
        OffsetTracker tracker = new OffsetTracker();
        tracker.stampHlc("never-seen", 42L);
        assertThat(tracker.pendingCommitCount()).isZero();
    }
}
