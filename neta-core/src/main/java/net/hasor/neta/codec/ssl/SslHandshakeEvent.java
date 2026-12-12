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

/**
 * Published when a TLS handshake starts or completes successfully.
 * <p>Handlers can use {@link #isComplete()} to identify a successful handshake.
 * {@link SslHandshakePhaseEnum#START} covers both the initial handshake and TLS 1.2 (or earlier)
 * renegotiation; {@link SslHandshakePhaseEnum#COMPLETE} follows successful handshake and peer identity
 * verification. {@link #isInitial()} distinguishes the initial handshake from renegotiation
 * in both phases.
 * <p>TLS 1.3 KeyUpdate and session tickets do not produce handshake events. Handshake
 * failures follow the pipeline error path; TLS close notifications use {@link SslCloseNotifyEvent}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-18
 * @see SslContext
 * @see SoEvent
 */
public final class SslHandshakeEvent extends SslEvent {
    private final SslHandshakePhaseEnum phase;
    private final boolean               initial;

    public SslHandshakeEvent(SslContext context, SslHandshakePhaseEnum phase, boolean initial) {
        super(context);
        this.phase = Objects.requireNonNull(phase, "phase");
        this.initial = initial;
    }

    /** Whether this event belongs to the initial handshake rather than renegotiation. */
    public boolean isInitial() {
        return this.initial;
    }

    /** Return the handshake phase reported by this event. */
    public SslHandshakePhaseEnum getPhase() {
        return this.phase;
    }

    /** Return whether this event reports the start of a handshake. */
    public boolean isStart() {
        return this.phase == SslHandshakePhaseEnum.START;
    }

    /** Return whether this event reports successful handshake completion. */
    public boolean isComplete() {
        return this.phase == SslHandshakePhaseEnum.COMPLETE;
    }

    @Override
    public String toString() {
        return "SslHandshakeEvent[context=" + this.context() + ", phase=" + this.phase + ", initial=" + this.initial + "]";
    }
}
