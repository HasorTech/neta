/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;

public final class QuicKeyUpdateTestSupport {
    private QuicKeyUpdateTestSupport() {
    }

    public static void reachUpdateThreshold(QuicChannel channel) {
        QuicAsyncChannelHandshake handshake = channel.asyncChannel().getHandshake();
        synchronized (handshake) {
            handshake.applicationKeys().reserveLastEncryptionForClose();
        }
    }

    public static void exhaustUnacknowledgedPhase(QuicChannel channel) throws Exception {
        QuicAsyncChannelHandshake handshake = channel.asyncChannel().getHandshake();
        synchronized (handshake) {
            reachUpdateThreshold(channel);
            // This protected packet was never submitted to UDP and cannot be acknowledged.
            handshake.build1RttPacket(new byte[] { QuicFrameType.PING });
            reachUpdateThreshold(channel);
        }
    }

    public static void exhaustIntegrityBudget(QuicChannel channel) {
        channel.asyncChannel().getHandshake().exhaustIntegrityBudget();
    }
}
