package io.onde.adapters.kafka;

import io.onde.adapters.core.OndeConnector;

/**
 * Adapter that bridges between a Kafka topic and an Onde producer chain. Direction (Kafka -&gt;
 * Onde or Onde -&gt; Kafka) and consumer group / checkpoint semantics will be configured at
 * construction time.
 *
 * <p>Placeholder shell: the kafka-clients consumer/producer wiring will land in a follow-up prompt.
 * This class exists so the module has a compilable entry point.
 */
public final class KafkaBridgeConnector implements OndeConnector {

    @Override
    public String name() {
        return "kafka-bridge";
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException("KafkaBridgeConnector is a placeholder");
    }

    @Override
    public void stop() {}
}
