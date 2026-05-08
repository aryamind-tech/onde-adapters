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
import io.onde.witness.core.EventSourceFactory;
import io.onde.witness.core.SourceConfig;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * SPI factory for {@link KafkaEventSource}. Registered via {@code
 * META-INF/services/io.onde.witness.core.EventSourceFactory}; discovered by the Witness server at
 * startup. Per the Option B distribution model ({@code SPEC_DECISIONS.md} D25 / D31) exactly one
 * {@link EventSourceFactory} should be on the classpath in any given Docker image — for the {@code
 * aryamind/onde-witness:0.1.0-kafka} image, that's this factory.
 */
public final class KafkaEventSourceFactory implements EventSourceFactory {

    public static final String TYPE = "kafka";

    @Override
    public String typeId() {
        return TYPE;
    }

    @Override
    public SourceConfig parseConfig(Map<String, Object> raw) {
        Objects.requireNonNull(raw, "raw");
        List<String> bootstrap = stringList(raw, "bootstrap_servers");
        List<String> topics = stringList(raw, "topics");
        String consumerGroup = requireString(raw, "consumer_group");
        KafkaSourceConfig.StartingOffset offset =
                parseOffset((String) raw.getOrDefault("starting_offset", "earliest"));
        Map<String, String> security = stringStringMap(raw.get("security"));
        int pollTimeoutMs =
                (int)
                        ((Number)
                                        raw.getOrDefault(
                                                "poll_timeout_ms",
                                                KafkaSourceConfig.DEFAULT_POLL_TIMEOUT_MS))
                                .intValue();
        int maxPollRecords =
                (int)
                        ((Number)
                                        raw.getOrDefault(
                                                "max_poll_records",
                                                KafkaSourceConfig.DEFAULT_MAX_POLL_RECORDS))
                                .intValue();
        return new KafkaSourceConfig(
                bootstrap, topics, consumerGroup, offset, security, pollTimeoutMs, maxPollRecords);
    }

    @Override
    public EventSource create(SourceConfig config) {
        if (!(config instanceof KafkaSourceConfig kafka)) {
            throw new IllegalArgumentException(
                    "kafka source requires KafkaSourceConfig, got "
                            + (config == null ? "null" : config.getClass().getName()));
        }
        return new KafkaEventSource(kafka);
    }

    private static String requireString(Map<String, Object> raw, String key) {
        Object v = raw.get(key);
        if (!(v instanceof String s) || s.isBlank()) {
            throw new IllegalArgumentException(
                    "kafka source requires non-empty '" + key + "' field; got " + v);
        }
        return s;
    }

    @SuppressWarnings("unchecked")
    private static List<String> stringList(Map<String, Object> raw, String key) {
        Object v = raw.get(key);
        if (!(v instanceof List<?> list) || list.isEmpty()) {
            throw new IllegalArgumentException(
                    "kafka source requires non-empty list '" + key + "'; got " + v);
        }
        List<String> out = new ArrayList<>(list.size());
        for (Object item : list) {
            if (!(item instanceof String s)) {
                throw new IllegalArgumentException(
                        "kafka source '" + key + "' must contain strings; got " + item);
            }
            out.add(s);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> stringStringMap(Object raw) {
        if (raw == null) {
            return Map.of();
        }
        if (!(raw instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("kafka source 'security' must be a map; got " + raw);
        }
        Map<String, String> out = new HashMap<>();
        for (var entry : map.entrySet()) {
            out.put(String.valueOf(entry.getKey()), String.valueOf(entry.getValue()));
        }
        return out;
    }

    private static KafkaSourceConfig.StartingOffset parseOffset(String raw) {
        return switch (raw.toLowerCase(Locale.ROOT)) {
            case "earliest" -> KafkaSourceConfig.StartingOffset.EARLIEST;
            case "latest" -> KafkaSourceConfig.StartingOffset.LATEST;
            default ->
                    throw new IllegalArgumentException(
                            "kafka source 'starting_offset' must be 'earliest' or 'latest'; got "
                                    + raw);
        };
    }
}
