/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.impl.Version;
import static org.junit.jupiter.api.Assertions.*;

final class KwikReorderedAckProbe extends KwikHandshakeAckProbe {
    private long    lower;
    private long    higher;
    private long    fresh;
    private boolean initialZeroAcknowledged;
    private boolean lateZeroPending;
    private long    confirmationCarrier = -1;
    private byte[]  replay;
    private long    prunedCarrier       = -1;

    KwikReorderedAckProbe(Version version, EncryptionLevel level) throws IOException {
        super(version, level);
    }

    @Override
    long wirePrefixNumber(long stockNumber) {
        if (level == EncryptionLevel.Handshake) {
            return 1; // Keep wire Handshake PN 0 available for the late-delivery assertion.
        }
        return stockNumber;
    }

    @Override
    void reserveProbeNumbers(long first) {
        lower = first;
        higher = first + 2;
        fresh = first + 3;
    }

    @Override
    void sendProbes() throws Exception {
        send(protect(higher, null));
        send(protect(lower, null));
        if (level == EncryptionLevel.Handshake) {
            lateZeroPending = true;
            sendLateZeroIfReady();
        }
    }

    @Override
    void onInitialZeroAck() throws Exception {
        initialZeroAcknowledged = true;
        sendLateZeroIfReady();
    }

    private void sendLateZeroIfReady() throws Exception {
        // Initial and Handshake ACK datagrams can arrive in either order.
        if (lateZeroPending && initialZeroAcknowledged) {
            lateZeroPending = false;
            send(protect(0, null));
        }
    }

    @Override
    void inspectProbeAck(long carrier, AckFrame ack) throws Exception {
        if (confirmationCarrier < 0) {
            if (acknowledges(ack, lower) && acknowledges(ack, higher) && (level == EncryptionLevel.Initial || acknowledges(ack, 0))) {
                assertFalse(acknowledges(ack, lower + 1), "The gap between the reordered packets was never sent");
                confirmationCarrier = carrier;
                replay = protect(fresh, carrier);
                send(replay);
            }
        } else if (prunedCarrier < 0 && acknowledges(ack, fresh)) {
            assertTrue(ack.getAckedPacketNumbers().allMatch(pn -> pn >= higher), "Acknowledged ranges were not pruned: " + ack);
            prunedCarrier = carrier;
            send(replay);
            afterQuietPeriod(150, this::finishReplay);
        } else if (prunedCarrier >= 0 && carrier > prunedCarrier && acknowledges(ack, fresh)) {
            fail("A replay generated a new acknowledgment of packet " + fresh);
        }
    }
}
