/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.frame;
import net.hasor.neta.channel.transport.quic.QuicException;

/** Protocol error tied to the frame type that triggered it. */
public final class QuicFrameException extends QuicException {
    private final long triggeringFrame;

    public QuicFrameException(long triggeringFrame, long errorCode, String message, Throwable cause) {
        super(errorCode, message, cause);
        this.triggeringFrame = triggeringFrame;
    }

    public long getTriggeringFrame() {
        return this.triggeringFrame;
    }
}
