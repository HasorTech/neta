/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicApplicationKeysTest {
    private static final byte[] CID    = new byte[8];
    private static final byte[] SECRET = new byte[32];
    private static final byte[] PING   = { 1 };

    @Test
    public void v2WriteUpdateUsesAppendixA5TrafficSecret() throws Exception {
        // The SHA-256 traffic-secret update in RFC 9369 A.5 is independent of the packet cipher.
        byte[] secret = QuicCrypto.hexToBytes("9ac312a7f877468ebe69422748ad00a15443f18203a07d6060f688f30f21632b");
        byte[] updated = QuicCrypto.hexToBytes("c69374c49e3d2a9466fa689e49d476db5d0dfbc87d32ceeaa6343fd0ae4c7d88");
        byte[][] original = QuicCrypto.derivePacketKeys(secret, QuicVersion.V2);
        byte[][] next = QuicCrypto.derivePacketKeys(updated, QuicVersion.V2);
        QuicApplicationKeys keys = new QuicApplicationKeys(QuicVersion.V2, secret, secret, System::nanoTime, new QuicAeadUsage());
        try {
            keys.confirmHandshake();
            keys.encrypt(CID, 0, PING, 100);
            keys.sent(0, null);
            keys.acknowledged(0);
            assertTrue(keys.requestUpdate(100));
            byte[] payload = { 1, 0, 0, 0 };
            byte[] wire = keys.encrypt(CID, 1, payload, 100);
            assertNull(QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, CID.length, original[0], original[1], original[2], 0));
            QuicPacket.ParsedPacket parsed = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, CID.length, next[0], next[1], original[2], 0);
            assertNotNull(parsed);
            assertEquals(4, parsed.headerBytes[0] & 4);
            assertArrayEquals(payload, parsed.payload);
        } finally {
            keys.destroy();
        }
    }

    @Test
    public void updateRequiresConfirmationAndActuallySentAcknowledgedPacket() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        assertFalse(f.keys.requestUpdate(100));
        f.keys.confirmHandshake();
        f.keys.encrypt(CID, 0, PING, 100);
        f.keys.acknowledged(0);
        assertFalse(f.keys.requestUpdate(100));
        f.keys.sent(0, null);
        assertFalse(f.keys.requestUpdate(100));
        f.keys.acknowledged(0);

        assertTrue(f.keys.requestUpdate(100));
        f.assertWriteKeys(1, 1);
        assertFalse(f.keys.requestUpdate(100));
    }

    @Test
    public void updatedPacketsUseVersionLabelAndKeepHeaderProtectionKey() throws Exception {
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            Fixture f = new Fixture(version);
            f.enableLocalUpdate();
            assertTrue(f.keys.requestUpdate(100));
            f.assertWriteKeys(1, 1);
        }
    }

    @Test
    public void peerUpdateAuthenticatesBeforeChangingEitherDirection() throws Exception {
        Fixture f = new Fixture(QuicVersion.V2);
        f.keys.confirmHandshake();
        byte[] forged = f.packet(1, 3);
        forged[forged.length - 1] ^= 1;
        byte[] original = forged.clone();
        assertNull(f.receive(forged));
        assertArrayEquals(original, forged);
        f.assertWriteKeys(0, 0);
        assertNotNull(f.receive(f.packet(1, 3)));
        f.assertWriteKeys(1, 1);
    }

    @Test
    public void delayedOldPacketRemainsReadableUntilThreePto() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        f.keys.confirmHandshake();

        assertNotNull(f.receive(f.packet(0, 1)));
        assertNotNull(f.receive(f.packet(1, 10)));
        assertEquals(300, f.keys.expiryDelayMillis());
        f.clock.set(TimeUnit.MILLISECONDS.toNanos(299));
        assertEquals(1, f.keys.expiryDelayMillis());
        assertNotNull(f.receive(f.packet(0, 9)));
        f.clock.set(TimeUnit.MILLISECONDS.toNanos(300));

        assertEquals(Long.MAX_VALUE, f.keys.expiryDelayMillis());
        assertNull(f.receive(f.packet(0, 8)));
        assertNotNull(f.receive(f.packet(1, 11)));
    }

    @Test
    public void oldKeyCannotAuthenticateHigherPacketNumber() throws Exception {
        Fixture f = updated();
        assertCode(QuicErrorCode.KEY_UPDATE_ERROR, () -> f.receive(f.packet(0, 11)));
    }

    @Test
    public void currentKeyCannotMoveBelowPreviouslyReceivedOldPacket() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        f.keys.confirmHandshake();
        f.receive(f.packet(0, 9));
        f.receive(f.packet(1, 12));
        assertCode(QuicErrorCode.KEY_UPDATE_ERROR, () -> f.receive(f.packet(1, 8)));
    }

    @Test
    public void secondPeerUpdateRequiresAckActuallySentForFirstUpdate() throws Exception {
        Fixture f = updated();
        assertCode(QuicErrorCode.KEY_UPDATE_ERROR, () -> f.receive(f.packet(2, 12)));
        f.keys.sent(0, QuicControlFrames.buildAckFrame(10, 0));

        assertNotNull(f.receive(f.packet(2, 12)));
        f.assertWriteKeys(2, 1);
    }

    @Test
    public void peerUpdateBeforeHandshakeConfirmationFailsWithoutAdvancing() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        assertCode(QuicErrorCode.KEY_UPDATE_ERROR, () -> f.receive(f.packet(1, 1)));
        f.assertWriteKeys(0, 0);
    }

    @Test
    public void ackForLaterPacketAlsoPermitsPeerUpdate() throws Exception {
        Fixture f = updated();
        assertNotNull(f.receive(f.packet(1, 11)));
        f.keys.sent(0, QuicControlFrames.buildAckFrame(11, 0));
        assertNotNull(f.receive(f.packet(2, 12)));
    }

    @Test
    public void ackForOldPhaseCannotPermitAnotherPeerUpdate() throws Exception {
        Fixture f = updated();
        f.keys.sent(0, QuicControlFrames.buildAckFrame(9, 0));
        assertCode(QuicErrorCode.KEY_UPDATE_ERROR, () -> f.receive(f.packet(2, 12)));
    }

    @Test
    public void v2DoesNotAcceptV1KeyUpdateLabel() throws Exception {
        Fixture f = new Fixture(QuicVersion.V2);
        f.keys.confirmHandshake();
        byte[] wrongSecret = QuicCrypto.tlsExpandLabel(SECRET, "quic ku", new byte[0], 32);
        byte[][] wrong = QuicCrypto.derivePacketKeys(wrongSecret, QuicVersion.V2);
        byte[] packet = QuicPacket.buildShortHeaderPacket(CID, 10, PING, wrong[0], wrong[1], f.hp, 1);
        assertNull(f.receive(packet));
        f.assertWriteKeys(0, 0);
        assertNotNull(f.receive(f.packet(1, 11)));
    }

    @Test
    public void authenticatedReservedBitIsRejectedBeforeKeyTransition() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        f.keys.confirmHandshake();
        byte[] wire = f.packet(1, 1);
        QuicPacket.ParsedPacket header = QuicPacket.unprotectShortHeader(wire, 0, wire.length, 8, f.hp, 0);
        header.headerBytes[0] |= 8;
        byte[][] keys = f.material(1);
        byte[] payload = new byte[] { 1, 0, 0, 0 };
        byte[] cipher = QuicCrypto.aesGcmEncrypt(keys[0], QuicCrypto.createNonce(keys[1], 1), payload, header.headerBytes);
        byte[] invalid = java.util.Arrays.copyOf(header.headerBytes, header.headerBytes.length + cipher.length);
        System.arraycopy(cipher, 0, invalid, header.headerBytes.length, cipher.length);
        QuicCrypto.applyHeaderProtection(invalid, 9, (header.headerBytes[0] & 3) + 1, f.hp, false);

        assertCode(QuicErrorCode.PROTOCOL_VIOLATION, () -> f.receive(invalid));
        f.assertWriteKeys(0, 0);
    }

    @Test
    public void subsequentLocalUpdateWaitsThreePtoAfterAck() throws Exception {
        Fixture f = updated();
        f.keys.sent(0, QuicControlFrames.buildAckFrame(10, 0));
        f.keys.acknowledged(0);
        assertFalse(f.keys.requestUpdate(100));
        f.clock.set(TimeUnit.MILLISECONDS.toNanos(299));
        assertFalse(f.keys.requestUpdate(100));
        f.clock.set(TimeUnit.MILLISECONDS.toNanos(300));
        assertTrue(f.keys.requestUpdate(100));
    }

    @Test
    public void peerCanRespondToSecondLocalUpdateAfterAckOnlyPacket() throws Exception {
        Fixture f = new Fixture(QuicVersion.V2);
        f.enableLocalUpdate();
        assertTrue(f.keys.requestUpdate(100));
        f.keys.encrypt(CID, 1, PING, 100);
        f.keys.sent(1, null);
        byte[][] phaseOne = f.material(1);
        byte[] ack = QuicPacket.buildShortHeaderPacket(CID, 10, QuicControlFrames.buildAckFrame(1, 0), phaseOne[0], phaseOne[1], f.hp, 1);
        assertNotNull(f.receive(ack));
        f.keys.acknowledged(1);
        f.clock.set(TimeUnit.MILLISECONDS.toNanos(300));
        assertTrue(f.keys.requestUpdate(100));
        f.assertWriteKeys(2, 2);
        f.keys.sent(2, null);
        assertNotNull(f.receive(f.packet(2, 11)));
    }

    @Test
    public void simultaneousUpdateDoesNotAdvanceWriteKeysTwice() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        f.enableLocalUpdate();

        assertTrue(f.keys.requestUpdate(100));
        assertNotNull(f.receive(f.packet(1, 1)));
        f.assertWriteKeys(1, 1);
    }

    @Test
    public void malformedHeaderDoesNotChangeActiveKeyPhase() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        assertNull(f.receive(new byte[8]));
        f.assertWriteKeys(0, 0);
        assertNotNull(f.receive(f.packet(0, 0)));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void onlyOneProtectedCloseRemainsWhenUpdateCannotStart(boolean application) throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        f.keys.reserveLastEncryptionForClose();
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.keys.encrypt(CID, 0, PING, 100));
        byte[] close = application ? new byte[] { QuicFrameType.CONNECTION_CLOSE_APP, 0, 1, 'x' } : new byte[] { QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.AEAD_LIMIT_REACHED, 0, 0 };
        byte[] wire = f.keys.encrypt(CID, 1, close, 100);
        assertArrayEquals(close, f.receive(wire).payload);
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.keys.encrypt(CID, 2, close, 100));
    }

    @Test
    public void integrityBudgetIsSharedAcrossKeyUpdates() throws Exception {
        Fixture f = new Fixture(QuicVersion.V2, new QuicAeadUsage(QuicApplicationKeys.INTEGRITY_LIMIT - 2));
        byte[] corrupted = f.packet(0, 0);
        corrupted[corrupted.length - 1] ^= 1;
        assertNull(f.receive(corrupted));
        f.enableLocalUpdate();
        assertTrue(f.keys.requestUpdate(100));
        assertNotNull(f.receive(f.packet(1, 1)));
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.receive(corrupted));
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.receive(f.packet(1, 2)));
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.keys.encrypt(CID, 2, PING, 100));
    }

    @Test
    public void destructionPreventsEncryptionDecryptionAndKeyUpdates() throws Exception {
        Fixture f = updated();
        f.keys.destroy();

        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.keys.encrypt(CID, 0, PING, 100));
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.receive(f.packet(1, 20)));
        assertCode(QuicErrorCode.AEAD_LIMIT_REACHED, () -> f.keys.requestUpdate(100));
    }

    @Test
    public void tlsHandoffClearsTlsApplicationKeysAndPacketProtectionRemainsUsable() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true);
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        server.verifyClientFinished(client.clientHandshakeFlight());

        byte[] clientSecret = client.getClientAppTrafficSecret();
        byte[] serverSecret = client.getServerAppTrafficSecret();
        byte[] peerClientSecret = server.getClientAppTrafficSecret();
        byte[] peerServerSecret = server.getServerAppTrafficSecret();
        QuicApplicationKeys clientKeys = new QuicApplicationKeys(QuicVersion.V1, serverSecret, clientSecret, System::nanoTime, new QuicAeadUsage());
        QuicApplicationKeys serverKeys = new QuicApplicationKeys(QuicVersion.V1, peerClientSecret, peerServerSecret, System::nanoTime, new QuicAeadUsage());
        try {
            client.discardApplicationKeys();
            server.discardApplicationKeys();
            assertNull(client.getClientAppTrafficSecret());
            assertNull(client.getServerAppTrafficSecret());
            assertNull(server.getClientAppTrafficSecret());
            assertNull(server.getServerAppTrafficSecret());
            assertArrayEquals(new byte[32], clientSecret);
            assertArrayEquals(new byte[32], serverSecret);
            assertArrayEquals(new byte[32], peerClientSecret);
            assertArrayEquals(new byte[32], peerServerSecret);

            byte[] requestPayload = { 1, 0, 0, 0 };
            byte[] responsePayload = { 0, 1, 0, 0 };
            byte[] request = clientKeys.encrypt(CID, 0, requestPayload, 100);
            byte[] response = serverKeys.encrypt(CID, 0, responsePayload, 100);
            QuicPacket.ParsedPacket receivedRequest = serverKeys.decrypt(request, 0, request.length, CID.length, -1, 100);
            QuicPacket.ParsedPacket receivedResponse = clientKeys.decrypt(response, 0, response.length, CID.length, -1, 100);
            assertNotNull(receivedRequest);
            assertNotNull(receivedResponse);
            assertArrayEquals(requestPayload, receivedRequest.payload);
            assertArrayEquals(responsePayload, receivedResponse.payload);
        } finally {
            clientKeys.destroy();
            serverKeys.destroy();
        }
    }

    private static Fixture updated() throws Exception {
        Fixture f = new Fixture(QuicVersion.V1);
        f.keys.confirmHandshake();
        assertNotNull(f.receive(f.packet(1, 10)));
        return f;
    }

    private interface Action {
        void run() throws Exception;
    }

    private static void assertCode(long code, Action action) throws Exception {
        QuicException failure = assertThrows(QuicException.class, action::run);
        assertEquals(code, failure.getErrorCode());
    }

    private static final class Fixture {
        final AtomicLong          clock = new AtomicLong();
        final QuicVersion         version;
        final QuicApplicationKeys keys;
        final byte[]              hp;
        long largest = -1;

        private Fixture(QuicVersion version) throws Exception {
            this(version, new QuicAeadUsage());
        }

        private Fixture(QuicVersion version, QuicAeadUsage usage) throws Exception {
            this.version = version;
            this.keys = new QuicApplicationKeys(version, SECRET, SECRET, clock::get, usage);
            this.hp = QuicCrypto.derivePacketKeys(SECRET, version)[2];
        }

        private byte[][] material(int generation) throws Exception {
            byte[] secret = SECRET.clone();
            for (int i = 0; i < generation; i++)
                secret = QuicCrypto.tlsExpandLabel(secret, version.getKeyLabelPrefix() + " ku", new byte[0], 32);

            return QuicCrypto.derivePacketKeys(secret, version);
        }

        private byte[] packet(int generation, long pn) throws Exception {
            byte[][] material = material(generation);
            return QuicPacket.buildShortHeaderPacket(CID, pn, PING, material[0], material[1], hp, generation & 1);
        }

        private QuicPacket.ParsedPacket receive(byte[] wire) throws Exception {
            QuicPacket.ParsedPacket result = keys.decrypt(wire, 0, wire.length, CID.length, largest, 100);
            if (result != null) {
                largest = Math.max(largest, result.packetNumber);
            }
            return result;
        }

        private void assertWriteKeys(int generation, long packetNumber) throws Exception {
            byte[] payload = { 1, 0, 0, 0 };
            byte[] wire = this.keys.encrypt(CID, packetNumber, payload, 100);
            byte[][] expectedKeys = this.material(generation);
            QuicPacket.ParsedPacket parsed = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, CID.length, expectedKeys[0], expectedKeys[1], this.hp, packetNumber - 1);
            assertNotNull(parsed);
            assertEquals(generation & 1, (parsed.headerBytes[0] & 4) >>> 2);
            assertEquals(packetNumber, parsed.packetNumber);
            assertArrayEquals(payload, parsed.payload);
        }

        private void enableLocalUpdate() throws Exception {
            keys.confirmHandshake();
            keys.encrypt(CID, 0, PING, 100);
            keys.sent(0, null);
            keys.acknowledged(0);
        }
    }
}
