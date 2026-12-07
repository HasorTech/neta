/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.crypto;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.*;
import java.security.spec.AlgorithmParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.MacSpi;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicCryptoSecretCleanupTest {
    @Test
    @Timeout(15)
    void hkdfExpansionErasesIntermediateBlocksOnSuccessAndFailure() throws Exception {
        runProbe("expand");
    }

    @Test
    @Timeout(15)
    void initialSecretsEraseIntermediateBlocksOnSuccessAndFailure() throws Exception {
        runProbe("initial");
    }

    @Test
    @Timeout(15)
    void packetKeysEraseIntermediateBlocksOnSuccessAndFailure() throws Exception {
        runProbe("packet");
    }

    private void runProbe(String mode) throws Exception {
        String classpath = Stream.of(QuicCryptoSecretCleanupTest.class, QuicCrypto.class, StringUtils.class).map(type -> {
            try {
                return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }).distinct().collect(Collectors.joining(File.pathSeparator));
        Path output = Files.createTempFile("neta-quic-hkdf-cleanup-", ".log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", classpath, Probe.class.getName(), mode).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "secret cleanup probe timed out");
            assertEquals(0, process.exitValue(), Files.readString(output));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(3, TimeUnit.SECONDS);
            }
            Files.deleteIfExists(output);
        }
    }

    public static final class Probe {
        private static final HexFormat    HEX     = HexFormat.of();
        private static final List<byte[]> OUTPUTS = new ArrayList<>();
        private static       int          invocations;
        private static       int          failOn;

        public static void main(String[] args) throws Exception {
            if (Security.insertProviderAt(new CapturingProvider(), 1) != 1) {
                throw new AssertionError("Could not install isolated HMAC provider");
            }
            if (args[0].equals("expand")) {
                checkExpand();
            } else if (args[0].equals("initial")) {
                checkInitial();
            } else if (args[0].equals("packet")) {
                checkPacket();
            } else {
                throw new AssertionError("Unexpected test mode");
            }
        }

        private static void checkExpand() throws Exception {
            byte[] prk = hex("077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5");
            byte[] info = hex("f0f1f2f3f4f5f6f7f8f9");
            byte[] originalPrk = prk.clone();
            byte[] originalInfo = info.clone();
            reset(0);
            byte[] result = QuicCrypto.hkdfExpand(prk, info, 70);
            checkBytes("RFC 5869 HKDF prefix", Arrays.copyOf(result, 42), hex("3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865"));
            checkOutputsCleared(3);
            checkBytes("PRK", prk, originalPrk);
            checkBytes("info", info, originalInfo);

            reset(2);
            expectInjectedFailure(() -> QuicCrypto.hkdfExpand(prk, info, 70));
            checkOutputsCleared(1);
            checkBytes("PRK after failure", prk, originalPrk);
            checkBytes("info after failure", info, originalInfo);
            reset(3);
            expectInjectedFailure(() -> QuicCrypto.hkdfExpand(prk, info, 70));
            checkOutputsCleared(2);
            checkBytes("PRK after second block", prk, originalPrk);
            checkBytes("info after second block", info, originalInfo);
        }

        private static void checkInitial() throws Exception {
            byte[] dcid = hex("8394c8f03e515708");
            byte[] original = dcid.clone();
            reset(0);
            byte[][] secrets = QuicCrypto.deriveInitialSecrets(dcid, QuicVersion.V1);
            checkBytes("client Initial secret", secrets[0], hex("c00cf151ca5be075ed0ebfb5c80323c42d6b7db67881289af4008f1f6c357aea"));
            checkBytes("server Initial secret", secrets[1], hex("3c199828fd139efd216c155ad844cc81fb82fa8d7446fa7d78be803acdda951b"));
            checkOutputsCleared(3);
            checkBytes("DCID", dcid, original);

            reset(3);
            expectInjectedFailure(() -> QuicCrypto.deriveInitialSecrets(dcid, QuicVersion.V1));
            checkOutputsCleared(2);
            checkBytes("DCID after failure", dcid, original);
            reset(2);
            expectInjectedFailure(() -> QuicCrypto.deriveInitialSecrets(dcid, QuicVersion.V1));
            checkOutputsCleared(1);
            checkBytes("DCID after early failure", dcid, original);
        }

        private static void checkPacket() throws Exception {
            byte[] secret = hex("c00cf151ca5be075ed0ebfb5c80323c42d6b7db67881289af4008f1f6c357aea");
            byte[] original = secret.clone();
            reset(0);
            byte[][] keys = QuicCrypto.derivePacketKeys(secret, QuicVersion.V1);
            checkBytes("packet key", keys[0], hex("1f369613dd76d5467730efcbe3b1a22d"));
            checkBytes("packet iv", keys[1], hex("fa044b2f42a3fd3b46fb255c"));
            checkBytes("header protection key", keys[2], hex("9f50449e04a0e810283a1e9933adedd2"));
            checkOutputsCleared(3);
            checkBytes("traffic secret", secret, original);

            reset(3);
            expectInjectedFailure(() -> QuicCrypto.derivePacketKeys(secret, QuicVersion.V1));
            checkOutputsCleared(2);
            checkBytes("traffic secret after failure", secret, original);
            reset(2);
            expectInjectedFailure(() -> QuicCrypto.derivePacketKeys(secret, QuicVersion.V1));
            checkOutputsCleared(1);
            checkBytes("traffic secret after early failure", secret, original);
        }

        private static void reset(int injectedFailure) {
            OUTPUTS.clear();
            invocations = 0;
            failOn = injectedFailure;
        }

        private static void checkOutputsCleared(int expected) {
            if (OUTPUTS.size() != expected) {
                throw new AssertionError("Expected " + expected + " HMAC outputs; got " + OUTPUTS.size());
            }
            for (int i = 0; i < OUTPUTS.size(); i++) {
                byte[] bytes = OUTPUTS.get(i);
                if (bytes.length != 32 || !Arrays.equals(bytes, new byte[bytes.length])) {
                    throw new AssertionError("HMAC intermediate " + i + " was not cleared");
                }
            }
        }

        private static void expectInjectedFailure(CheckedAction action) throws Exception {
            try {
                action.run();
                throw new AssertionError("Injected provider failure was not propagated");
            } catch (ProviderException failure) {
                if (!"injected HMAC failure".equals(failure.getMessage())) {
                    throw failure;
                }
            }
        }

        private static void checkBytes(String name, byte[] actual, byte[] expected) {
            if (!Arrays.equals(actual, expected)) {
                throw new AssertionError(name + " changed: " + HEX.formatHex(actual));
            }
        }

        private static byte[] hex(String value) {
            return HEX.parseHex(value);
        }

        private interface CheckedAction {
            void run() throws Exception;
        }
    }

    public static final class CapturingProvider extends Provider {
        public CapturingProvider() {
            super("NetaCleanupTest", "1.0", "Isolated HMAC cleanup test provider");
            put("Mac.HmacSHA256", CapturingMac.class.getName());
        }
    }

    public static final class CapturingMac extends MacSpi {
        private final Mac delegate;

        public CapturingMac() {
            try {
                this.delegate = Mac.getInstance("HmacSHA256", "SunJCE");
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }

        @Override
        protected int engineGetMacLength() {
            return this.delegate.getMacLength();
        }

        @Override
        protected void engineInit(Key key, AlgorithmParameterSpec params) throws InvalidKeyException, InvalidAlgorithmParameterException {
            if (params == null) {
                this.delegate.init(key);
            } else {
                this.delegate.init(key, params);
            }
        }

        @Override
        protected void engineUpdate(byte input) {
            this.delegate.update(input);
        }

        @Override
        protected void engineUpdate(byte[] input, int offset, int length) {
            this.delegate.update(input, offset, length);
        }

        @Override
        protected byte[] engineDoFinal() {
            if (++Probe.invocations == Probe.failOn) {
                throw new ProviderException("injected HMAC failure");
            }
            byte[] result = this.delegate.doFinal();
            Probe.OUTPUTS.add(result);
            return result;
        }

        @Override
        protected void engineReset() {
            this.delegate.reset();
        }
    }
}
