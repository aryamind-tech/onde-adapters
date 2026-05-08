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

import io.onde.witness.core.SourceConfig;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Strongly-typed configuration for {@link KafkaEventSource}.
 *
 * <p>Loaded from the {@code input:} block of the Witness YAML config, e.g.:
 *
 * <pre>
 * input:
 *   type: kafka
 *   bootstrap_servers: ["broker1:9092", "broker2:9092"]
 *   topics: ["payments", "orders"]
 *   consumer_group: onde-witness-prod
 *   starting_offset: earliest
 *   poll_timeout_ms: 1000
 *   max_poll_records: 500
 *   security:
 *     # arbitrary kafka-clients properties forwarded verbatim, e.g.:
 *     security.protocol: SASL_SSL
 *     sasl.mechanism: OAUTHBEARER
 * </pre>
 */
public record KafkaSourceConfig(
        List<String> bootstrapServers,
        List<String> topics,
        String consumerGroup,
        StartingOffset startingOffset,
        Map<String, String> securityProperties,
        int pollTimeoutMs,
        int maxPollRecords)
        implements SourceConfig {

    public static final int DEFAULT_POLL_TIMEOUT_MS = 1000;
    public static final int DEFAULT_MAX_POLL_RECORDS = 500;

    public KafkaSourceConfig {
        Objects.requireNonNull(bootstrapServers, "bootstrapServers");
        Objects.requireNonNull(topics, "topics");
        Objects.requireNonNull(consumerGroup, "consumerGroup");
        Objects.requireNonNull(startingOffset, "startingOffset");
        if (bootstrapServers.isEmpty()) {
            throw new IllegalArgumentException("bootstrapServers must not be empty");
        }
        if (topics.isEmpty()) {
            throw new IllegalArgumentException("topics must not be empty");
        }
        if (consumerGroup.isBlank()) {
            throw new IllegalArgumentException("consumerGroup must not be blank");
        }
        if (pollTimeoutMs <= 0) {
            throw new IllegalArgumentException("pollTimeoutMs must be positive");
        }
        if (maxPollRecords <= 0) {
            throw new IllegalArgumentException("maxPollRecords must be positive");
        }
        bootstrapServers = List.copyOf(bootstrapServers);
        topics = List.copyOf(topics);
        securityProperties = securityProperties == null ? Map.of() : Map.copyOf(securityProperties);
    }

    @Override
    public String type() {
        return KafkaEventSourceFactory.TYPE;
    }

    /** Where to start reading when no committed offset exists for this consumer group. */
    public enum StartingOffset {
        EARLIEST,
        LATEST;

        public String kafkaProperty() {
            return this == EARLIEST ? "earliest" : "latest";
        }
    }
}
