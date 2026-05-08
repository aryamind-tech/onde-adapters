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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.witness.core.SourceConfig;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link KafkaEventSourceFactory#parseConfig}. */
class KafkaEventSourceFactoryTest {

    private final KafkaEventSourceFactory factory = new KafkaEventSourceFactory();

    @Test
    void typeIdIsKafka() {
        assertThat(factory.typeId()).isEqualTo("kafka");
    }

    @Test
    void parseMinimalConfig() {
        SourceConfig parsed =
                factory.parseConfig(
                        Map.of(
                                "bootstrap_servers", List.of("broker1:9092"),
                                "topics", List.of("payments"),
                                "consumer_group", "onde-witness"));
        assertThat(parsed).isInstanceOf(KafkaSourceConfig.class);
        KafkaSourceConfig kafka = (KafkaSourceConfig) parsed;
        assertThat(kafka.bootstrapServers()).containsExactly("broker1:9092");
        assertThat(kafka.topics()).containsExactly("payments");
        assertThat(kafka.consumerGroup()).isEqualTo("onde-witness");
        assertThat(kafka.startingOffset()).isEqualTo(KafkaSourceConfig.StartingOffset.EARLIEST);
        assertThat(kafka.pollTimeoutMs()).isEqualTo(KafkaSourceConfig.DEFAULT_POLL_TIMEOUT_MS);
        assertThat(kafka.maxPollRecords()).isEqualTo(KafkaSourceConfig.DEFAULT_MAX_POLL_RECORDS);
    }

    @Test
    void parseFullConfigWithSecurity() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("bootstrap_servers", List.of("b1:9092", "b2:9092"));
        raw.put("topics", List.of("payments", "orders"));
        raw.put("consumer_group", "wit");
        raw.put("starting_offset", "latest");
        raw.put("poll_timeout_ms", 250);
        raw.put("max_poll_records", 100);
        raw.put(
                "security",
                Map.of("security.protocol", "SASL_SSL", "sasl.mechanism", "OAUTHBEARER"));
        KafkaSourceConfig parsed = (KafkaSourceConfig) factory.parseConfig(raw);
        assertThat(parsed.bootstrapServers()).hasSize(2);
        assertThat(parsed.topics()).containsExactly("payments", "orders");
        assertThat(parsed.startingOffset()).isEqualTo(KafkaSourceConfig.StartingOffset.LATEST);
        assertThat(parsed.pollTimeoutMs()).isEqualTo(250);
        assertThat(parsed.maxPollRecords()).isEqualTo(100);
        assertThat(parsed.securityProperties())
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "OAUTHBEARER");
    }

    @Test
    void missingBootstrapServersIsRejected() {
        assertThatThrownBy(
                        () ->
                                factory.parseConfig(
                                        Map.of("topics", List.of("p"), "consumer_group", "g")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bootstrap_servers");
    }

    @Test
    void blankConsumerGroupIsRejected() {
        assertThatThrownBy(
                        () ->
                                factory.parseConfig(
                                        Map.of(
                                                "bootstrap_servers", List.of("b:9092"),
                                                "topics", List.of("p"),
                                                "consumer_group", "")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("consumer_group");
    }

    @Test
    void invalidStartingOffsetIsRejected() {
        assertThatThrownBy(
                        () ->
                                factory.parseConfig(
                                        Map.of(
                                                "bootstrap_servers",
                                                List.of("b:9092"),
                                                "topics",
                                                List.of("p"),
                                                "consumer_group",
                                                "g",
                                                "starting_offset",
                                                "middle")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("starting_offset");
    }
}
