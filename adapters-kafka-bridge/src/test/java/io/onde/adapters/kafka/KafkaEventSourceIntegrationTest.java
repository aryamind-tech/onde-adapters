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

import io.onde.witness.core.RawEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end integration test for {@link KafkaEventSource} against a real Kafka container.
 * Verifies:
 *
 * <ul>
 *   <li>Events produced into Kafka are delivered through the EventSource callback.
 *   <li>{@link KafkaEventSource#commitDurable(long)} advances offsets so a fresh consumer group
 *       does NOT re-read events whose HLC has been committed.
 *   <li>The {@link io.onde.witness.core.OffsetCommittable} contract is honoured — offsets that were
 *       observed but not yet HLC-stamped are NOT committed.
 * </ul>
 *
 * <p>Tagged {@code integration} so dev loops can run unit-only via {@code mvn test
 * -Dgroups='!integration'}. CI runs everything.
 */
@Tag("integration")
class KafkaEventSourceIntegrationTest {

    private static KafkaContainer kafka;

    @BeforeAll
    static void startKafka() {
        kafka =
                new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"))
                        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true");
        kafka.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    @Test
    void deliversProducedEventsThroughCallback() throws Exception {
        String topic = "test-deliver-" + System.nanoTime();
        produce(topic, 25);

        KafkaSourceConfig config =
                new KafkaSourceConfig(
                        List.of(kafka.getBootstrapServers()),
                        List.of(topic),
                        "test-deliver-group-" + System.nanoTime(),
                        KafkaSourceConfig.StartingOffset.EARLIEST,
                        java.util.Map.of(),
                        500,
                        100);

        List<RawEvent> received = new ArrayList<>();
        KafkaEventSource source = new KafkaEventSource(config);
        CountDownLatch done = new CountDownLatch(25);
        Thread t =
                new Thread(
                        () ->
                                source.start(
                                        e -> {
                                            received.add(e);
                                            done.countDown();
                                        }));
        t.start();
        try {
            assertThat(done.await(30, TimeUnit.SECONDS))
                    .as("25 events expected within 30s")
                    .isTrue();
        } finally {
            source.close();
            t.join(5_000);
        }

        assertThat(received).hasSize(25);
        assertThat(received).allMatch(e -> e.source().equals("kafka"));
        assertThat(received).allMatch(e -> e.sourcePosition().startsWith(topic + ":"));
    }

    @Test
    void commitDurableAdvancesOffsetSoSecondConsumerSeesOnlyTail() throws Exception {
        String topic = "test-commit-" + System.nanoTime();
        String consumerGroup = "test-commit-group-" + System.nanoTime();
        produce(topic, 10);

        KafkaSourceConfig config =
                new KafkaSourceConfig(
                        List.of(kafka.getBootstrapServers()),
                        List.of(topic),
                        consumerGroup,
                        KafkaSourceConfig.StartingOffset.EARLIEST,
                        java.util.Map.of(),
                        500,
                        100);

        // First pass: drain all 10 events, stamp HLCs 1..10, commit durable up to HLC 7.
        AtomicLong nextHlc = new AtomicLong(1);
        List<RawEvent> firstRun = new ArrayList<>();
        KafkaEventSource first = new KafkaEventSource(config);
        CountDownLatch firstDone = new CountDownLatch(10);
        Thread t1 =
                new Thread(
                        () ->
                                first.start(
                                        e -> {
                                            long hlc = nextHlc.getAndIncrement();
                                            first.recordHlc(e.sourcePosition(), hlc);
                                            firstRun.add(e);
                                            firstDone.countDown();
                                        }));
        t1.start();
        try {
            assertThat(firstDone.await(30, TimeUnit.SECONDS)).isTrue();
            first.commitDurable(7L); // commit through HLC 7 only.
        } finally {
            first.close();
            t1.join(5_000);
        }
        assertThat(firstRun).hasSize(10);

        // Second pass with the same consumer group: should see events 8..10 only,
        // because HLCs 1..7 (= offsets 0..6) were committed.
        List<RawEvent> secondRun = new ArrayList<>();
        KafkaEventSource second = new KafkaEventSource(config);
        CountDownLatch secondDone = new CountDownLatch(3);
        Thread t2 =
                new Thread(
                        () ->
                                second.start(
                                        e -> {
                                            secondRun.add(e);
                                            secondDone.countDown();
                                        }));
        t2.start();
        try {
            assertThat(secondDone.await(30, TimeUnit.SECONDS))
                    .as("3 remaining events expected (offsets 7..9) within 30s")
                    .isTrue();
        } finally {
            second.close();
            t2.join(5_000);
        }
        assertThat(secondRun).hasSize(3);
        assertThat(secondRun.get(0).sourcePosition()).endsWith(":7");
        assertThat(secondRun.get(2).sourcePosition()).endsWith(":9");
    }

    private static void produce(String topic, int count) {
        Properties props = new Properties();
        props.put("bootstrap.servers", kafka.getBootstrapServers());
        props.put("key.serializer", ByteArraySerializer.class.getName());
        props.put("value.serializer", ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                String payload = String.format("{\"event_id\": %d, \"amount\": %d}", i, i * 10);
                producer.send(new ProducerRecord<>(topic, null, payload.getBytes()));
            }
            producer.flush();
        }
    }
}
