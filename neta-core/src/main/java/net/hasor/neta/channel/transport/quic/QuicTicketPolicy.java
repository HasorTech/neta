/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
/** Server-side application policy for resumption tickets and replayable QUIC early data. */
@FunctionalInterface
public interface QuicTicketPolicy {
    /** Accept eligible early data after the transport has checked the ticket. */
    QuicTicketPolicy ACCEPT = (context, savedState) -> true;

    /** Issue resumption-only tickets and decline early data offered with an older ticket. */
    QuicTicketPolicy REJECT = new QuicTicketPolicy() {
        @Override
        public byte[] snapshotForTicket(QuicTicketContext context) {
            return null;
        }

        @Override
        public boolean acceptEarlyData(QuicTicketContext context, byte[] savedState) {
            return false;
        }
    };

    /** Return up to 65535 bytes to remember, an empty snapshot, or null for resumption only. */
    default byte[] snapshotForTicket(QuicTicketContext context) {
        return new byte[0];
    }

    /** savedState is an independent copy of the application snapshot associated with this ticket. */
    boolean acceptEarlyData(QuicTicketContext context, byte[] savedState);
}
