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

final class KwikAckRangeLimitProbe extends KwikHandshakeAckProbe {
    private static final int MAX_RANGES     = 64;
    private static final int SPARSE_PACKETS = 70;

    private enum Stage {
        BURST,
        DRAIN,
        DUPLICATE,
        CONFIRM,
        BELOW_FLOOR
    }

    private final long[] sparse         = new long[SPARSE_PACKETS];
    private       long   confirmation;
    private       long   boundary;
    private       long   prunedCarrier;
    private       long   largestCarrier = -1;
    private       long   last;
    private       byte[] firstWire;
    private       byte[] penultimateWire;
    private       Stage  stage          = Stage.BURST;

    KwikAckRangeLimitProbe(Version version, EncryptionLevel level) throws IOException {
        super(version, level);
    }

    @Override
    void reserveProbeNumbers(long first) {
        // Use two-byte packet numbers so the oldest probe still reconstructs after 70 sparse deliveries.
        sparse[0] = Math.max(256, first);
        for (int i = 1; i < sparse.length; i++) {
            sparse[i] = sparse[i - 1] + 2;
        }
        last = sparse[sparse.length - 1];
        confirmation = last + 1;
        boundary = last + 2;
    }

    @Override
    void sendProbes() throws Exception {
        for (int i = 0; i < sparse.length; i++) {
            byte[] wire = protect(sparse[i], null);
            if (i == 0) {
                firstWire = wire;
            } else if (i == sparse.length - 2) {
                penultimateWire = wire;
            }
            send(wire);
        }
    }

    @Override
    void inspectProbeAck(long carrier, AckFrame ack) throws Exception {
        if (carrier <= largestCarrier) {
            return;
        }
        largestCarrier = carrier;
        switch (stage) {
            case BURST -> {
                if (acknowledges(ack, last)) {
                    assertEquals(MAX_RANGES, ack.getAcknowledgedRanges().size());
                    assertTrue(ack.getAckedPacketNumbers().allMatch(pn -> pn > sparse[0]), "oldest sparse packet survived at capacity");
                    stage = Stage.DRAIN;
                    afterQuietPeriod(200, () -> replayOldest(carrier));
                }
            }
            case DRAIN -> {
            }
            case DUPLICATE -> fail("A new ACK followed replay of the oldest evicted packet: " + ack);
            case CONFIRM -> {
                if (acknowledges(ack, confirmation)) {
                    assertFloor(ack);
                    prunedCarrier = carrier;
                    stage = Stage.BELOW_FLOOR;
                    send(penultimateWire);
                    send(protect(last - 1, null));
                    send(protect(boundary, null));
                }
            }
            case BELOW_FLOOR -> {
                if (carrier > prunedCarrier) {
                    assertFloor(ack);
                    if (acknowledges(ack, boundary)) {
                        afterQuietPeriod(10, this::finishReplay);
                    }
                }
            }
        }
    }

    private void replayOldest(long snapshotCarrier) throws IOException {
        stage = Stage.DUPLICATE;
        send(firstWire);
        afterQuietPeriod(200, () -> {
            stage = Stage.CONFIRM;
            send(protect(confirmation, snapshotCarrier));
        });
    }

    private void assertFloor(AckFrame ack) {
        assertTrue(ack.getAckedPacketNumbers().allMatch(pn -> pn >= last), "ACK includes packets below the pruned floor: " + ack);
    }
}
