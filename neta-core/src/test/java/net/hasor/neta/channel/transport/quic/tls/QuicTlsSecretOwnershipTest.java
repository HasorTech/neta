/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.ProviderException;
import java.security.Security;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.crypto.Mac;
import net.hasor.cobble.ArrayUtils;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.crypto.QuicFaultMacProvider;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicTlsSecretOwnershipTest {
    @Test
    void successfulDerivationRetiresSharedAndMasterSecrets(@TempDir Path directory) throws Exception {
        runProbe(directory, "success");
    }

    @Test
    void handshakeDerivationFailureClearsUnpublishedState(@TempDir Path directory) throws Exception {
        runProbe(directory, "failure");
    }

    @Test
    void applicationDerivationFailureDoesNotPublishPartialState(@TempDir Path directory) throws Exception {
        runProbe(directory, "application-failure");
    }

    private void runProbe(Path directory, String mode) throws Exception {
        String classpath = Stream.of(Probe.class, QuicTlsEngine.class, ArrayUtils.class).map(type -> {
            try {
                return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
        }).distinct().collect(Collectors.joining(File.pathSeparator));
        Path log = directory.resolve("tls-secret-ownership.log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", classpath, Probe.class.getName(), mode).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(25, TimeUnit.SECONDS), "TLS secret ownership probe timed out");
            assertEquals(0, process.exitValue(), Files.readString(log));
            assertTrue(Files.readString(log).contains("TLS_SECRETS_OK"));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(3, TimeUnit.SECONDS);
            }
        }
    }

    /** The failing provider is registered only in this subprocess. */
    public static final class Probe {
        public static void main(String[] args) throws Exception {
            boolean testSuccess = "success".equals(args[0]);
            boolean testFailure = "failure".equals(args[0]);
            boolean testApplicationFailure = "application-failure".equals(args[0]);
            QuicFaultMacProvider.FaultMac.useDefaultProvider();
            Security.insertProviderAt(new QuicFaultMacProvider(), 1);
            if (!"NetaQuicFaultMac".equals(Mac.getInstance("HmacSHA256").getProvider().getName())) {
                throw new AssertionError("fault provider was not selected");
            }
            for (boolean client : new boolean[] { true, false }) {
                QuicFaultMacProvider.FaultMac.reset(0);
                Fixture success = new Fixture(client);
                success.deriveHandshake();
                int stages = QuicFaultMacProvider.FaultMac.calls();
                if (stages < 12) {
                    throw new AssertionError("too few handshake derivation stages: " + stages);
                }
                if (testSuccess) {
                    wiped(success.shared, "successful shared secret");
                    wiped(success.privateScalar, "successful ephemeral private scalar");
                    byte[] master = expectedMasterSecret();
                    byte[] expectedResumption = QuicResumptionSecrets.resumptionMaster(master, QuicCrypto.sha256(new byte[0]));
                    byte[] nonce = { 1, 2 };
                    byte[] expectedPsk = QuicResumptionSecrets.ticketPsk(expectedResumption, nonce);
                    if (!success.engine.matchesMasterSecret(master)) {
                        throw new AssertionError("master secret was not retained for the Finished transcript");
                    }
                    var retained = success.engine.masterRetentionStatus();
                    var erased = success.engine.masterErasureStatus();
                    success.engine.deriveApplicationSecrets();
                    if (!success.engine.matchesMasterSecret(master) || !retained.getAsBoolean()) {
                        throw new AssertionError("application derivation discarded master secret before client Finished");
                    }
                    if (success.engine.getClientHandshakeKeys() == null || success.engine.getServerHandshakeKeys() == null || success.engine.getClientAppTrafficSecret() == null || success.engine.getServerAppTrafficSecret() == null) {
                        throw new AssertionError("successful derivation did not retain its published output");
                    }
                    success.engine.deriveResumptionMaster();
                    if (!erased.getAsBoolean() || !Arrays.equals(expectedPsk, success.engine.deriveTicketPsk(nonce))) {
                        throw new AssertionError("resumption master derivation or master retirement failed");
                    }
                }
                if (testApplicationFailure) {
                    QuicFaultMacProvider.FaultMac.reset(2);
                    try {
                        success.engine.deriveApplicationSecrets();
                        throw new AssertionError("second application secret derivation unexpectedly succeeded");
                    } catch (ProviderException expected) {
                        if (!expected.getMessage().equals("injected HKDF failure 2")) {
                            throw expected;
                        }
                    }
                    if (success.engine.getClientAppTrafficSecret() != null || success.engine.getServerAppTrafficSecret() != null) {
                        throw new AssertionError("partial application secret was published after derivation failed");
                    }
                }
                success.engine.discardHandshakeKeys();
                success.engine.discardApplicationKeys();
                success.engine.destroyResumptionSecret();

                if (testFailure) {
                    for (int failAt = 1; failAt <= stages; failAt++) {
                        QuicFaultMacProvider.FaultMac.reset(failAt);
                        Fixture failed = new Fixture(client);
                        try {
                            failed.deriveHandshake();
                            throw new AssertionError("derivation " + failAt + " unexpectedly succeeded");
                        } catch (ProviderException expected) {
                            if (!expected.getMessage().equals("injected HKDF failure " + failAt)) {
                                throw expected;
                            }
                        }
                        wiped(failed.shared, "failed shared secret at " + failAt);
                        wiped(failed.privateScalar, "failed ephemeral private scalar at " + failAt);
                        if (failed.engine.hasHandshakeSecrets()) {
                            throw new AssertionError("partial handshake output was published at " + failAt);
                        }
                    }
                }
                System.out.println("TLS_SECRETS_OK " + (client ? "client " : "server ") + stages);
            }
        }

        private static final class Fixture {
            private final QuicTlsEngine engine;
            private final byte[]        shared        = new byte[32];
            private final byte[]        privateScalar = new byte[32];

            private Fixture(boolean client) throws Exception {
                this.engine = QuicTlsTestSupport.engine(new SslCertConfig(), new QuicSoConfig(), null, client, "localhost");
                Arrays.fill(this.shared, (byte) 0x51);
                Arrays.fill(this.privateScalar, (byte) 0x37);
            }

            void deriveHandshake() throws Exception {
                this.engine.deriveHandshakeSecrets(this.shared, this.privateScalar, MessageDigest.getInstance("SHA-256"));
            }
        }

        private static byte[] expectedMasterSecret() throws Exception {
            byte[] emptyHash = QuicCrypto.sha256(new byte[0]);
            byte[] zeros = new byte[32];
            byte[] shared = new byte[32];
            Arrays.fill(shared, (byte) 0x51);
            byte[] early = QuicCrypto.hkdfExtract(zeros, zeros);
            byte[] handshake = QuicCrypto.hkdfExtract(QuicCrypto.deriveSecret(early, "derived", emptyHash), shared);
            return QuicCrypto.hkdfExtract(QuicCrypto.deriveSecret(handshake, "derived", emptyHash), zeros);
        }

        private static void wiped(byte[] data, String description) {
            if (!allZero(data)) {
                throw new AssertionError(description + " was not erased");
            }
        }

        private static boolean allZero(byte[] bytes) {
            for (byte value : bytes) {
                if (value != 0) {
                    return false;
                }
            }
            return true;
        }
    }
}
