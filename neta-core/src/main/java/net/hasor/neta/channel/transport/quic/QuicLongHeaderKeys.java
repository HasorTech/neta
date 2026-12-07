/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/** Owns Initial and Handshake packet keys, including Initial keys retained during a version change. */
final class QuicLongHeaderKeys {
    private byte[][] clientInitialKeys;
    private byte[][] serverInitialKeys;
    private byte[][] originalInitialReadKeys;
    private byte[][] alternateInitialReadKeys;
    private boolean  discarded;
    private byte[][] clientHandshakeKeys;
    private byte[][] serverHandshakeKeys;

    void installHandshake(byte[][] client, byte[][] server) {
        this.clientHandshakeKeys = client;
        this.serverHandshakeKeys = server;
    }

    byte[][] handshakeKeys(boolean client) {
        return client ? this.clientHandshakeKeys : this.serverHandshakeKeys;
    }

    void discardHandshake() {
        eraseKeys(this.clientHandshakeKeys);
        eraseKeys(this.serverHandshakeKeys);
        this.clientHandshakeKeys = null;
        this.serverHandshakeKeys = null;
    }

    byte[][] initialKeys(boolean client) {
        return client ? this.clientInitialKeys : this.serverInitialKeys;
    }

    boolean initialDiscarded() {
        return this.discarded;
    }

    void retainOriginalClientKeys() {
        this.originalInitialReadKeys = this.clientInitialKeys;
        this.clientInitialKeys = null;
    }

    byte[][] originalClientKeys() {
        return this.originalInitialReadKeys;
    }

    void deriveInitial(byte[] cid, QuicVersion version) throws Exception {
        discardAlternateInitialReadKeys();
        byte[][] secrets = QuicCrypto.deriveInitialSecrets(cid, version);
        byte[][] clientKeys = null;
        byte[][] serverKeys = null;
        try {
            clientKeys = QuicCrypto.derivePacketKeys(secrets[0], version);
            serverKeys = QuicCrypto.derivePacketKeys(secrets[1], version);
            eraseKeys(this.clientInitialKeys);
            eraseKeys(this.serverInitialKeys);
            this.clientInitialKeys = clientKeys;
            this.serverInitialKeys = serverKeys;
        } catch (Exception e) {
            eraseKeys(clientKeys);
            eraseKeys(serverKeys);
            throw e;
        } finally {
            eraseKeys(secrets);
        }
    }

    byte[][] alternateServerKeys(byte[] cid, QuicVersion alternate) throws Exception {
        if (this.alternateInitialReadKeys == null) {
            byte[][] secrets = QuicCrypto.deriveInitialSecrets(cid, alternate);
            try {
                this.alternateInitialReadKeys = QuicCrypto.derivePacketKeys(secrets[1], alternate);
            } finally {
                eraseKeys(secrets);
            }
        }
        return this.alternateInitialReadKeys;
    }

    void discardAlternateInitialReadKeys() {
        eraseKeys(this.alternateInitialReadKeys);
        this.alternateInitialReadKeys = null;
    }

    boolean discardInitial() {
        if (this.discarded) {
            return false;
        }
        this.discarded = true;
        discardAlternateInitialReadKeys();
        eraseKeys(this.originalInitialReadKeys);
        eraseKeys(this.clientInitialKeys);
        eraseKeys(this.serverInitialKeys);
        this.originalInitialReadKeys = null;
        this.clientInitialKeys = null;
        this.serverInitialKeys = null;
        return true;
    }

    private static void eraseKeys(byte[][] keys) {
        if (keys != null) {
            for (byte[] key : keys) {
                if (key != null) {
                    Arrays.fill(key, (byte) 0);
                }
            }
        }
    }
}
