/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/** TLS 1.3 SHA-256 resumption key schedule. */
final class QuicResumptionSecrets {
    private QuicResumptionSecrets() {
    }

    static byte[] resumptionMaster(byte[] masterSecret, byte[] clientFinishedTranscriptHash) throws Exception {
        return QuicCrypto.deriveSecret(masterSecret, "res master", clientFinishedTranscriptHash);
    }

    static byte[] ticketPsk(byte[] resumptionMaster, byte[] nonce) throws Exception {
        return QuicCrypto.tlsExpandLabel(resumptionMaster, "resumption", nonce, 32);
    }

    static byte[] clientEarlyTraffic(byte[] psk, byte[] completeClientHelloHash) throws Exception {
        byte[] earlySecret = QuicCrypto.hkdfExtract(new byte[32], psk);
        try {
            return QuicCrypto.deriveSecret(earlySecret, "c e traffic", completeClientHelloHash);
        } finally {
            Arrays.fill(earlySecret, (byte) 0);
        }
    }

    static byte[] binder(byte[] psk, byte[] transcriptHash) throws Exception {
        byte[] earlySecret = QuicCrypto.hkdfExtract(new byte[32], psk);
        byte[] binderKey = null;
        try {
            binderKey = QuicCrypto.deriveSecret(earlySecret, "res binder", QuicCrypto.sha256(new byte[0]));
            return QuicCrypto.finishedVerifyData(binderKey, transcriptHash);
        } finally {
            Arrays.fill(earlySecret, (byte) 0);
            if (binderKey != null) {
                Arrays.fill(binderKey, (byte) 0);
            }
        }
    }
}
