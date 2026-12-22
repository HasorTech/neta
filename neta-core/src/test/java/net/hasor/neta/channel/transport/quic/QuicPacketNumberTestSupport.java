/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.List;
import java.util.Map;
import net.hasor.cobble.concurrent.future.Future;

public final class QuicPacketNumberTestSupport {
    private QuicPacketNumberTestSupport() {
    }

    public static Future<Long> pingWithLastUsableNumber(QuicChannel channel) throws Exception {
        QuicChannelAsync transport = channel.asyncChannel();
        QuicAsyncChannelHandshake handshake = transport.getHandshake();
        long previous = (1L << 62) - 3;
        synchronized (transport) {
            synchronized (handshake) {
                long next = handshake.getLastSndAppPacketNumber() + 1;
                handshake.reservePacketNumbers(QuicAsyncChannelHandshake.LEVEL_APP, previous + 1 - next);
                QuicSentPacketTracker sent = handshake.getSentPacketTracker();
                sent.onPacketSent(previous, null, 30, false);
                sent.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { previous, previous }), -1);
                return channel.ping(3000);
            }
        }
    }

    public static void seedReceivedApplicationNumber(QuicChannel channel, long largest) {
        QuicChannelAsync transport = channel.asyncChannel();
        synchronized (transport) {
            transport.getHandshake().updateMaxAppPacketNumber(largest);
            // Model an established connection whose earlier ACK history was already confirmed.
            // Otherwise jumping from the handshake to the upper boundary creates an artificial 62-bit gap.
            QuicAckTracker tracker = transport.getAckTracker();
            tracker.onPacketReceived(largest, true);
            byte[] ack = tracker.encodeAckFrame(true);
            tracker.ackSent(0, ack);
            tracker.confirmAcks(List.of(new long[] { 0, 0 }));
            tracker.commitGeneratedAck();
        }
    }

    public static long applicationProbeTimeout(QuicChannel channel) {
        return channel.asyncChannel().getSentPacketTracker().getApplicationProbeTimeout();
    }

    public static long simulateApplicationPtoBackoff(QuicChannel channel, int probes) {
        QuicSentPacketTracker tracker = channel.asyncChannel().getSentPacketTracker();
        synchronized (tracker) {
            long base = tracker.getApplicationProbeTimeout();
            for (int i = 0; i < probes; i++) {
                tracker.onPtoSent();
            }
            return base;
        }
    }

    public static boolean hasApplicationPtoBackoff(QuicChannel channel) {
        QuicSentPacketTracker tracker = channel.asyncChannel().getSentPacketTracker();
        synchronized (tracker) {
            return tracker.getBackedOffApplicationProbeTimeout() > tracker.getApplicationProbeTimeout();
        }
    }

    public static Map<Long, Long> applicationSendTimesMillis(QuicChannel channel) {
        QuicChannelAsync transport = channel.asyncChannel();
        // A loopback peer can observe a datagram before the sender records it.
        synchronized (transport.getHandshake()) {
            return transport.getSentPacketTracker().unackedSendTimesMillis(QuicSentPacketTracker.APPLICATION);
        }
    }

    public static void prepareSlowStartPacing(QuicChannel channel, long window, long firstRttMillis, long secondRttMillis) {
        var tracker = channel.asyncChannel().getSentPacketTracker();
        synchronized (tracker) {
            tracker.resetPathEstimates();
            tracker.recordRttSample(firstRttMillis, 0);
            tracker.recordRttSample(secondRttMillis, 0);
            var controller = tracker.getCongestionControl();
            controller.onPacketsAcked(window - controller.getCwnd(), Long.MAX_VALUE, true);
            org.junit.jupiter.api.Assertions.assertEquals(window, controller.getCwnd());
        }
    }

    public static Future<QuicChannel> closeWithFullWindow(QuicChannel channel, String reason) {
        QuicChannelAsync transport = channel.asyncChannel();
        synchronized (transport) {
            QuicSentPacketTracker tracker = transport.getSentPacketTracker();
            long number = transport.getHandshake().nextAppPacketNumber();
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, number, null, Math.toIntExact(tracker.sendAllowance(null)), true, true);
            return channel.closeWithError(QuicErrorCode.NO_ERROR, reason);
        }
    }

    public static int applicationPacketSize(QuicChannel channel, int frameSize) {
        return channel.asyncChannel().getHandshake().applicationPacketSize(frameSize);
    }

    public static long skipApplicationNumber(QuicChannel channel) {
        return skipApplicationNumbers(channel, 1);
    }

    public static long skipApplicationNumbers(QuicChannel channel, int count) {
        return channel.asyncChannel().getHandshake().reservePacketNumbers(QuicAsyncChannelHandshake.LEVEL_APP, count);
    }
}
