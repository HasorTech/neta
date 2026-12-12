/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Objects;
import java.util.Optional;

/** A decision about 0-RTT and, at ticket issuance, the application snapshot to save. */
public final class QuicTicketDecision {
    public static final int                MAX_SNAPSHOT_BYTES = 65535;
    public static final QuicTicketDecision ALLOW              = new QuicTicketDecision(true, Optional.empty());
    public static final QuicTicketDecision REJECT             = new QuicTicketDecision(false, Optional.empty());
    private final       boolean            allowed;
    private final       Optional<byte[]>   snapshot;

    private QuicTicketDecision(boolean allowed, Optional<byte[]> snapshot) {
        this.allowed = allowed;
        this.snapshot = snapshot;
    }

    /** Allows 0-RTT and saves a defensive copy of a nonempty application snapshot. */
    public static QuicTicketDecision allow(byte[] snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        if (snapshot.length == 0 || snapshot.length > MAX_SNAPSHOT_BYTES) {
            throw new IllegalArgumentException("Ticket snapshot must contain 1 to 65535 bytes");
        }
        return new QuicTicketDecision(true, Optional.of(snapshot.clone()));
    }

    public boolean isAllowed() {
        return this.allowed;
    }

    public Optional<byte[]> snapshot() {
        return this.snapshot.map(byte[]::clone);
    }
}
