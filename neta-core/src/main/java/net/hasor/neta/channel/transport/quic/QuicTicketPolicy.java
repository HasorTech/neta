/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Optional;

/** Application policy for using QUIC resumption tickets with replayable 0-RTT data. */
public interface QuicTicketPolicy {
    QuicTicketPolicy ACCEPT = fixed(QuicTicketDecision.ALLOW);
    QuicTicketPolicy REJECT = fixed(QuicTicketDecision.REJECT);

    /** Decides whether to allow 0-RTT and supplies an optional snapshot for a ticket issued by the server. */
    QuicTicketDecision decideTicket(QuicTicketContext context);

    /**
     * Checks the peer's ticket for a 0-RTT attempt after the local decision allows it.
     * A server receives its saved snapshot from the ticket presented by the client.
     * A client receives an empty snapshot because TLS keeps the server's ticket contents opaque.
     */
    boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot);

    private static QuicTicketPolicy fixed(QuicTicketDecision decision) {
        return new QuicTicketPolicy() {
            @Override
            public QuicTicketDecision decideTicket(QuicTicketContext context) {
                return decision;
            }

            @Override
            public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot) {
                return decision.isAllowed();
            }
        };
    }
}
