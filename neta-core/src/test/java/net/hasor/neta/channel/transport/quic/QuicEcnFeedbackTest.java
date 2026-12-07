/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicEcnFeedbackTest {
    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2 })
    void nonEctPacketsCannotProduceCeCongestionEvents(int space) throws Exception {
        QuicSentPacketTracker normal = new QuicSentPacketTracker(System::nanoTime);
        QuicSentPacketTracker feedback = new QuicSentPacketTracker(System::nanoTime);
        for (long pn = 0; pn < 2; pn++) {
            normal.onPacketSent(space, pn, new byte[] { 1 }, 1200, true, true);
            feedback.onPacketSent(space, pn, new byte[] { 1 }, 1200, true, true);
            normal.onAckReceived(space, List.of(new long[] { pn, pn }), 0);
            var acknowledged = feedback.onAckReceived(space, List.of(new long[] { pn, pn }), pn + 1);
            assertEquals(1, acknowledged.ackedPayloads.size());
            assertEquals(normal.getCongestionControl().getCwnd(), feedback.getCongestionControl().getCwnd());
            assertEquals(normal.getBytesInFlight(), feedback.getBytesInFlight());
        }
    }
}
