/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;

/** AES-GCM integrity budget shared across encryption levels and key generations. */
final class QuicAeadUsage {
    private long failures;

    QuicAeadUsage() {
        this(0);
    }

    QuicAeadUsage(long failures) {
        this.failures = failures;
    }

    void check() throws QuicException {
        if (this.failures >= QuicApplicationKeys.INTEGRITY_LIMIT) {
            throw new QuicException(QuicErrorCode.AEAD_LIMIT_REACHED, "Connection authentication limit exhausted");
        }
    }

    void exhaust() {
        this.failures = QuicApplicationKeys.INTEGRITY_LIMIT;
    }

    void failed() throws QuicException {
        this.failures++;
        check();
    }
}
