/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.function.BooleanSupplier;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.transport.quic.QuicServerRoutes.CidKey;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import net.hasor.neta.channel.transport.quic.packet.QuicVersionNegotiation;
import net.hasor.neta.channel.transport.udp.UdpTransport;

/** Writes server responses that do not require handshake or connection state. */
final class QuicStatelessServerResponses {
    private static final Logger                   logger = Logger.getLogger(QuicStatelessServerResponses.class);
    private final        UdpTransport             transport;
    private final        QuicServerRoutes         routes;
    private final        QuicStatelessResetTokens resetTokens;
    private final        QuicRetryTokens          retryTokens;
    private final        SecureRandom             random;
    private final        int                      cidLength;
    private final        BooleanSupplier          printLog;

    QuicStatelessServerResponses(UdpTransport transport, QuicServerRoutes routes, QuicStatelessResetTokens resetTokens, QuicRetryTokens retryTokens, SecureRandom random, int cidLength, BooleanSupplier printLog) {
        this.transport = transport;
        this.routes = routes;
        this.resetTokens = resetTokens;
        this.retryTokens = retryTokens;
        this.random = random;
        this.cidLength = cidLength;
        this.printLog = printLog;
    }

    /**
     * Sends a Stateless Reset packet (RFC 9000 §10.3) to a peer carrying an unknown Connection ID,
     * with a 16-byte token at the end of the packet.
     */
    void sendReset(SocketAddress localAddr, SocketAddress remoteAddr, byte[] dcid, int triggerLength) {
        // Minimum Stateless Reset size: at least 21 bytes (RFC 9000 §10.3.1)
        // and must be shorter than the triggering packet
        int maxLen = Math.min(triggerLength - 1, 43);
        if (maxLen < 21) {
            return; // Too small to send a valid Stateless Reset
        }

        // Build Stateless Reset: random header bytes + 16-byte token
        // The first byte must NOT look like a Long Header (bit 7 = 0) per §17.3.1
        // and the Fixed Bit must be set to 1 (bit 6 = 1)
        int payloadLen = maxLen - 16; // space for random + header
        byte[] resetPacket = new byte[maxLen];
        this.random.nextBytes(resetPacket);
        resetPacket[0] = (byte) ((resetPacket[0] & 0x3F) | 0x40); // Short Header form + Fixed Bit

        byte[] resetToken;
        try {
            resetToken = this.resetTokens.compute(dcid);
        } catch (IllegalStateException failure) {
            if (this.resetTokens.isClosed()) {
                return;
            }
            throw failure;
        }
        System.arraycopy(resetToken, 0, resetPacket, payloadLen, 16);

        try {
            CidKey key = new CidKey(dcid);
            synchronized (this.routes) {
                // Route publication and this nonblocking write must be ordered (RFC 9000 §21.11).
                if (!this.transport.isOpen() || this.routes.hasRoute(key)) {
                    return;
                }

                this.transport.send(ByteBuffer.wrap(resetPacket), localAddr, remoteAddr);
            }

            if (this.printLog.getAsBoolean()) {
                logger.info("[QUIC] sent StatelessReset to " + remoteAddr + " len=" + maxLen);
            }
        } catch (IOException e) {
            logger.error("Failed to send Stateless Reset: " + e.getMessage());
        }
    }

    /**
     * Sends a Version Negotiation packet (RFC 9000 §17.2.1) to the remote address, advertising
     * the QUIC versions currently supported.
     */
    void sendVersionNegotiation(SocketAddress localAddr, SocketAddress remoteAddr, byte[] clientDcid, byte[] clientScid) {
        int[] supportedVersions = new int[] { QuicVersion.VERSION_1, QuicVersion.VERSION_2 };
        byte[] packet = QuicVersionNegotiation.encode(clientDcid, clientScid, supportedVersions);

        try {
            ByteBuffer buf = ByteBuffer.wrap(packet);
            this.transport.send(buf, localAddr, remoteAddr);
            if (this.printLog.getAsBoolean()) {
                logger.info("[QUIC] sent VersionNegotiation to " + remoteAddr);
            }
        } catch (IOException e) {
            logger.error("Failed to send Version Negotiation: " + e.getMessage());
        }
    }

    /**
     * Sends a Retry packet (RFC 9000 §17.2.5) to the client, containing a new CID chosen by the
     * server and an address-validation token.
     */
    void sendRetry(SocketAddress localAddr, SocketAddress remoteAddr, byte[] clientDcid, byte[] clientScid, QuicVersion version) {
        // Generate a new server CID.
        int cidLen = Math.max(8, this.cidLength);
        byte[] newServerCid = new byte[cidLen];

        do {
            this.random.nextBytes(newServerCid);
        } while (Arrays.equals(newServerCid, clientDcid));

        // Generate the Retry token.
        byte[] retryToken;
        try {
            retryToken = this.retryTokens.issue(remoteAddr, version.getVersion(), clientDcid, newServerCid, clientScid);
        } catch (Exception e) {
            logger.error("Failed to create Retry token: " + e.getMessage());
            return;
        }

        byte[] packet;
        try {
            packet = QuicRetryPacket.encode(version, clientDcid, clientScid, newServerCid, retryToken);
        } catch (Exception e) {
            logger.error("Failed to compute Retry Integrity Tag: " + e.getMessage());
            return;
        }

        try {
            ByteBuffer buf = ByteBuffer.wrap(packet);
            this.transport.send(buf, localAddr, remoteAddr);
            if (this.printLog.getAsBoolean()) {
                logger.info("[QUIC] sent Retry to " + remoteAddr);
            }
        } catch (IOException e) {
            logger.error("Failed to send Retry packet: " + e.getMessage());
        }
    }
}
