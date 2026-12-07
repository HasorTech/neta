/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.util.Objects;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.SoEventData;

/**
 * Published when a TLS handshake starts or completes successfully.
 * <p>Handlers must inspect {@link #phase ()} before treating the TLS context as ready.
 * {@link SslHandshakePhaseEnum#START} covers both the initial handshake and TLS 1.2 (or earlier)
 * renegotiation; {@link SslHandshakePhaseEnum#COMPLETE} follows successful handshake and peer identity
 * verification. {@link #initial ()} distinguishes the initial handshake from renegotiation
 * in both phases.
 * <p>TLS 1.3 KeyUpdate and session tickets do not produce handshake events. Handshake
 * failures follow the pipeline error path; TLS close notifications use {@link SslCloseNotifyEvent}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-18
 * @see SslContext
 * @see SoEvent
 */
public record SslHandshakeEvent(SslContext context, SslHandshakePhaseEnum phase, boolean initial) implements SoEventData {
    public SslHandshakeEvent(SslContext context, SslHandshakePhaseEnum phase, boolean initial) {
        this.context = context;
        this.phase = Objects.requireNonNull(phase, "phase");
        this.initial = initial;
    }

    /** Whether this event belongs to the initial handshake rather than renegotiation. */
    @Override
    public boolean initial() {
        return this.initial;
    }

    @Override
    public String toString() {
        return "SslHandshakeEvent[context=" + this.context + ", phase=" + this.phase + ", initial=" + this.initial + "]";
    }
}
