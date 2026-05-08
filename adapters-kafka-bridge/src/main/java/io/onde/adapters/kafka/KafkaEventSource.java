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

import io.onde.witness.core.EventSource;
import io.onde.witness.core.OffsetCommittable;
import io.onde.witness.core.RawEvent;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link EventSource} that consumes from Apache Kafka.
 *
 * <h2>Lifecycle</h2>
 *
 * <ol>
 *   <li>{@link #start} subscribes to the configured topics and enters the poll loop. Each {@link
 *       ConsumerRecord} is converted to a {@link RawEvent} and handed to the pipeline's callback.
 *   <li>{@link #commitDurable} is called by the pipeline after each {@code .owp} file is durably
 *       written. The corresponding Kafka offsets advance.
 *   <li>{@link #close} wakes up the poll loop and shuts the consumer down.
 * </ol>
 *
 * <h2>Offset semantics</h2>
 *
 * <p>{@code enable.auto.commit} is forced off. Offsets advance only via {@link #commitDurable},
 * never automatically — a crash between event delivery and durable write must therefore re-deliver
 * the events on the next start.
 */
public final class KafkaEventSource implements EventSource, OffsetCommittable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaEventSource.class);

    private final KafkaSourceConfig config;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final OffsetTracker offsetTracker;
    // KafkaConsumer is not thread-safe — every method call must happen on the
    // poll thread. commitDurable() can be invoked from the pipeline's rotation
    // thread, so it submits a task here and the poll loop drains it between
    // polls. consumer.wakeup() is the one method documented as cross-thread
    // safe; we use it to break out of poll() promptly when a task is queued.
    private final LinkedBlockingQueue<Runnable> pendingTasks = new LinkedBlockingQueue<>();
    private final java.util.concurrent.atomic.AtomicBoolean closed =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    private volatile boolean running;
    private volatile boolean started;

    public KafkaEventSource(KafkaSourceConfig config) {
        this(config, new KafkaConsumer<>(buildProperties(config)));
    }

    /** Visible for tests — allows injecting a pre-configured / mock consumer. */
    KafkaEventSource(KafkaSourceConfig config, KafkaConsumer<byte[], byte[]> consumer) {
        this.config = Objects.requireNonNull(config, "config");
        this.consumer = Objects.requireNonNull(consumer, "consumer");
        this.offsetTracker = new OffsetTracker();
    }

    static Properties buildProperties(KafkaSourceConfig config) {
        Properties props = new Properties();
        props.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.join(",", config.bootstrapServers()));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.consumerGroup());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.startingOffset().kafkaProperty());
        // Off — pipeline drives commits explicitly via commitDurable().
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.toString(config.maxPollRecords()));
        props.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        props.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        for (var entry : config.securityProperties().entrySet()) {
            props.put(entry.getKey(), entry.getValue());
        }
        return props;
    }

    @Override
    public void start(Consumer<RawEvent> callback) {
        Objects.requireNonNull(callback, "callback");
        started = true;
        consumer.subscribe(config.topics());
        running = true;
        LOG.info(
                "KafkaEventSource starting: topics={}, group={}, bootstrap={}",
                config.topics(),
                config.consumerGroup(),
                config.bootstrapServers());
        try {
            while (running) {
                drainPendingTasks();
                try {
                    var records = consumer.poll(Duration.ofMillis(config.pollTimeoutMs()));
                    for (ConsumerRecord<byte[], byte[]> record : records) {
                        var tp =
                                new org.apache.kafka.common.TopicPartition(
                                        record.topic(), record.partition());
                        String sourcePosition =
                                record.topic() + ":" + record.partition() + ":" + record.offset();
                        offsetTracker.observe(tp, record.offset(), sourcePosition);
                        callback.accept(toRawEvent(record, sourcePosition));
                    }
                } catch (WakeupException e) {
                    // wakeup() is used both for close (running=false) and to
                    // break out of poll when a task is queued. Re-throw only
                    // when close() requested shutdown.
                    if (!running) {
                        throw e;
                    }
                }
            }
            // Drain any tasks queued just before the close signal.
            drainPendingTasks();
        } catch (WakeupException e) {
            if (running) {
                throw e;
            }
        } finally {
            try {
                consumer.close();
            } catch (RuntimeException e) {
                LOG.warn("KafkaConsumer.close() raised in poll-thread finally", e);
            }
            LOG.info("KafkaEventSource poll loop exited");
        }
    }

    private void drainPendingTasks() {
        Runnable task;
        while ((task = pendingTasks.poll()) != null) {
            task.run();
        }
    }

    /**
     * Inform the source that an event with a given Onde HLC has just been delivered to the
     * pipeline. Called by the pipeline immediately after assigning the HLC, so the offset tracker
     * can later commit the right Kafka offset for that event.
     */
    public void recordHlc(String sourcePosition, long hlc) {
        offsetTracker.stampHlc(sourcePosition, hlc);
    }

    @Override
    public void commitDurable(long upToHlc) {
        var commits = offsetTracker.offsetsUpTo(upToHlc);
        if (commits.isEmpty()) {
            return;
        }
        // Marshal the commit to the poll thread — KafkaConsumer enforces
        // single-threaded access. Wait synchronously so the pipeline knows
        // the offset is durably committed before it advances.
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<RuntimeException> failure = new AtomicReference<>();
        pendingTasks.add(
                () -> {
                    try {
                        consumer.commitSync(commits);
                        LOG.debug(
                                "Committed {} partition offsets up to HLC {}",
                                commits.size(),
                                upToHlc);
                    } catch (RuntimeException e) {
                        LOG.error("Kafka commitSync failed; offsets remain pending", e);
                        failure.set(e);
                    } finally {
                        done.countDown();
                    }
                });
        consumer.wakeup();
        try {
            if (!done.await(30, TimeUnit.SECONDS)) {
                throw new RuntimeException(
                        "Kafka commit did not complete within 30s — poll thread may be stalled");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while awaiting Kafka commit", e);
        }
        RuntimeException err = failure.get();
        if (err != null) {
            throw err;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running = false;
        if (started) {
            // Poll thread owns the consumer — signal it; the start() finally
            // block calls consumer.close(). Caller is expected to join the
            // poll thread to ensure cleanup is observed. wakeup() is safe to
            // call any time (even on an already-closed consumer it is a
            // no-op or throws IllegalStateException, which we swallow).
            try {
                consumer.wakeup();
            } catch (RuntimeException ignored) {
                // poll thread already cleaned up — nothing left to wake.
            }
        } else {
            // start() was never called: no poll thread to marshal to. Closing
            // here is the first cross-thread access on this consumer instance,
            // which Kafka considers safe.
            try {
                consumer.close();
            } catch (RuntimeException e) {
                LOG.warn("KafkaConsumer.close() raised", e);
            }
        }
    }

    /** Visible for tests. */
    OffsetTracker offsetTracker() {
        return offsetTracker;
    }

    private RawEvent toRawEvent(ConsumerRecord<byte[], byte[]> record, String sourcePosition) {
        return new RawEvent(
                config.type(),
                sourcePosition,
                record.timestamp(),
                record.key(),
                record.value() == null ? new byte[0] : record.value(),
                extractHeaders(record));
    }

    private static Map<String, byte[]> extractHeaders(ConsumerRecord<byte[], byte[]> record) {
        Map<String, byte[]> out = new HashMap<>();
        for (Header h : record.headers()) {
            out.put(h.key(), h.value() == null ? new byte[0] : h.value());
        }
        return out;
    }
}
