/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class QuicReceiveCreditTestSupport {
    private QuicReceiveCreditTestSupport() {
    }

    public static long received(QuicChannel channel) {
        return channel.asyncChannel().getFlowControl().getConnectionBytesReceived();
    }

    public static void assertRetirementHistory(QuicChannel channel, long streamId, boolean retained) {
        QuicChannelAsync connection = channel.asyncChannel();
        assertEquals(retained, connection.hasRetiredStream(streamId));
        assertEquals(!retained, connection.matchesRetiredStreamFinalSize(streamId, 2, true));
    }

    public static int retainedStreamStates(QuicChannel channel) {
        return channel.asyncChannel().retainedStreamStateCount();
    }

    public static int retainedReassemblyPages(QuicChannel channel) {
        return channel.asyncChannel().retainedReceivePages();
    }
}
