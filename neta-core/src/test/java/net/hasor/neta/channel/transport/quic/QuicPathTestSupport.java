/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketOption;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

public final class QuicPathTestSupport {
    private QuicPathTestSupport() {
    }

    public static void assertRetiredPathsReleased(QuicChannel channel) {
        QuicChannelAsync transport = channel.asyncChannel();
        synchronized (transport) {
            assertNull(transport.alternatePath(), "alternate path");
            assertNull(transport.validatedFallback(), "validated fallback");
        }
    }

    public static BooleanSupplier captureAlternateProbe(QuicChannel channel) {
        return channel.asyncChannel().alternatePath().budget::hasPendingChallenge;
    }

    public static boolean previousPathProbePending(QuicChannel channel) {
        return channel.asyncChannel().previousPathProbe() != null;
    }

    public static boolean fallbackPathPresent(QuicChannel channel) {
        return channel.asyncChannel().validatedFallback() != null;
    }

    public static boolean hasApplicationAckHistory(QuicChannel channel) {
        return channel.asyncChannel().getAckTracker().encodeAckFrame(false) != null;
    }

    public static boolean hasUnusedPeerCid(QuicChannel channel) {
        return channel.asyncChannel().getCidManager().hasUnusedRemoteCids(1);
    }

    public static boolean hasActivePeerCid(QuicChannel channel) {
        return channel.asyncChannel().getCidManager().getActiveRemoteCid() != null;
    }

    public static void simulateShortPreferredChallenge(QuicChannel channel) {
        var transport = channel.asyncChannel();
        synchronized (transport) {
            var budget = transport.preferredProbe().budget;
            synchronized (budget) {
                assertEquals(1200, budget.sentChallengeSize());
                budget.reduceSentChallengeSize(100);
            }
        }
    }

    public static long preferredProbeSendAllowance(QuicChannel channel) {
        var transport = channel.asyncChannel();
        synchronized (transport) {
            var path = transport.preferredProbe();
            return path == null ? -1 : transport.getSentPacketTracker().sendAllowance(path.probeFlight);
        }
    }

    public static void blockActivePathWithQueuedChallenge(QuicChannel channel) throws Exception {
        var transport = channel.asyncChannel();
        synchronized (transport) {
            transport.getPathValidator().onMigrationStart(null);
            channel.pathChallenge();
            assertTrue(transport.hasPendingControls());
        }
    }

    public static boolean verifyFragmentationOption(QuicChannel channel) throws Exception {
        var socket = channel.asyncChannel().ownerUdp();
        for (SocketOption<?> option : socket.supportedOptions()) {
            if ("IP_DONTFRAGMENT".equals(option.name())) {
                assertEquals(Boolean.TRUE, socket.getOption(option), option.name());
                System.out.println("QUIC UDP IP_DONTFRAGMENT=true");
                return true;
            }
        }
        System.out.println("QUIC UDP IP_DONTFRAGMENT unavailable");
        return false;
    }
}
