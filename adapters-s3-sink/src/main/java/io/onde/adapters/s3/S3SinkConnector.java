package io.onde.adapters.s3;

import io.onde.adapters.core.OndeConnector;

/**
 * Sink that uploads closed Onde Chronicle Queue segments to S3 per the T20 protocol: on {@code
 * segment.closed}, upload the segment file and write a {@code segment.uploaded} event back to the
 * producer chain. The S3 bucket lives in the producer's own cloud account so sovereignty is
 * preserved.
 *
 * <p>Placeholder shell: the AWS SDK S3 multipart upload, Merkle-root verification and
 * segment.uploaded write-back will land in a follow-up prompt. This class exists so the module has
 * a compilable entry point.
 */
public final class S3SinkConnector implements OndeConnector {

    @Override
    public String name() {
        return "s3-sink";
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException("S3SinkConnector is a placeholder");
    }

    @Override
    public void stop() {}
}
