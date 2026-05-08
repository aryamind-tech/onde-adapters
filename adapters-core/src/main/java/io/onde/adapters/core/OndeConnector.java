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
package io.onde.adapters.core;

/**
 * Lifecycle contract every Onde connector implements. A connector is either an adapter (captures
 * from an external system, produces to Onde) or a sink (consumes from Onde, writes to an external
 * system).
 *
 * <p>This is the entire shared surface. Configuration, checkpointing, threading, and error handling
 * are each connector's own concern — there is no plugin framework here, only this contract.
 */
public interface OndeConnector extends AutoCloseable {

    /** Stable, human-readable identifier — used in logs and metrics. */
    String name();

    /** Begin pulling or pushing events. Must be idempotent. */
    void start() throws Exception;

    /**
     * Stop cleanly: flush in-flight work, persist the checkpoint, and release resources. Must be
     * idempotent and safe to call from a shutdown hook.
     */
    void stop() throws Exception;

    @Override
    default void close() throws Exception {
        stop();
    }
}
