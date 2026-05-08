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
