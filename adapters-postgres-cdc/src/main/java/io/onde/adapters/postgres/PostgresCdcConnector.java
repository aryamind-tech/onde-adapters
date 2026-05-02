package io.onde.adapters.postgres;

import io.onde.adapters.core.OndeConnector;

/**
 * Adapter that streams PostgreSQL logical-replication changes onto an Onde producer chain via the
 * Debezium embedded engine.
 *
 * <p>Placeholder shell: the embedded engine wiring, snapshot vs. streaming mode, and checkpoint
 * persistence will land in a follow-up prompt. This class exists so the module has a compilable
 * entry point.
 */
public final class PostgresCdcConnector implements OndeConnector {

    @Override
    public String name() {
        return "postgres-cdc";
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException("PostgresCdcConnector is a placeholder");
    }

    @Override
    public void stop() {}
}
