/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.ProviderException;
import java.security.Security;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.crypto.Mac;
import net.hasor.cobble.ArrayUtils;
import net.hasor.neta.channel.transport.quic.crypto.QuicFaultMacProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static net.hasor.cobble.reflect.FieldUtils.readDeclaredField;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicApplicationKeyFailureTest {
    @Test
    void derivationFailuresDoNotMutateCallerSecretsAndSuccessOwnsItsKeys(@TempDir Path directory) throws Exception {
        String classpath = Stream.of(Probe.class, QuicApplicationKeys.class, ArrayUtils.class).map(type -> {
            try {
                return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
        }).distinct().collect(Collectors.joining(File.pathSeparator));
        Path log = directory.resolve("failure-probe.log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", classpath, Probe.class.getName()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(20, TimeUnit.SECONDS), "isolated provider probe timed out");
            assertEquals(0, process.exitValue(), Files.readString(log));
            assertTrue(Files.readString(log).contains("ALL_STAGES_OK"));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(3, TimeUnit.SECONDS);
            }
        }
    }

    /** JCA provider registration is restricted to this subprocess. */
    public static final class Probe {
        public static void main(String[] args) throws Exception {
            QuicFaultMacProvider.FaultMac.useDefaultProvider();
            Security.insertProviderAt(new QuicFaultMacProvider(), 1);
            if (!"NetaQuicFaultMac".equals(Mac.getInstance("HmacSHA256").getProvider().getName())) {
                throw new AssertionError("fault provider was not selected");
            }
            byte[] read = new byte[32];
            byte[] write = new byte[32];
            Arrays.fill(read, (byte) 0x35);
            Arrays.fill(write, (byte) 0x69);
            byte[] readSnapshot = read.clone();
            byte[] writeSnapshot = write.clone();

            QuicFaultMacProvider.FaultMac.reset(0);
            QuicApplicationKeys reference = create(read, write);
            int stages = QuicFaultMacProvider.FaultMac.calls();
            reference.destroy();
            if (stages < 9) {
                throw new AssertionError("too few HKDF operations observed: " + stages);
            }
            for (int failAt = 1; failAt <= stages; failAt++) {
                QuicFaultMacProvider.FaultMac.reset(failAt);
                try {
                    QuicApplicationKeys unexpected = create(read, write);
                    unexpected.destroy();
                    throw new AssertionError("derivation " + failAt + " unexpectedly succeeded");
                } catch (ProviderException expected) {
                    if (!expected.getMessage().equals("injected HKDF failure " + failAt) || QuicFaultMacProvider.FaultMac.calls() != failAt) {
                        throw expected;
                    }
                }
                unchanged(read, readSnapshot, write, writeSnapshot);
            }

            QuicFaultMacProvider.FaultMac.reset(0);
            QuicApplicationKeys sender = create(read, write);
            QuicApplicationKeys receiver = create(write, read);
            try {
                byte[] cid = { 1, 2, 3, 4, 5, 6, 7, 8 };
                byte[] payload = { 3, 2, 1 };
                byte[] wire = sender.encrypt(cid, 0, payload, 100);
                QuicPacket.ParsedPacket packet = receiver.decrypt(wire, 0, wire.length, cid.length, -1, 100);
                if (packet == null || !Arrays.equals(payload, packet.payload)) {
                    throw new AssertionError("successful keys failed real packet protection");
                }
            } finally {
                sender.destroy();
                receiver.destroy();
            }
            assertDestroyed(sender);
            assertDestroyed(receiver);
            unchanged(read, readSnapshot, write, writeSnapshot);
            System.out.println("ALL_STAGES_OK " + stages);
        }

        // Rejected encryption alone cannot prove that key bytes were overwritten.
        private static void assertDestroyed(QuicApplicationKeys keys) throws IllegalAccessException {
            if (!(boolean) readDeclaredField(keys, "destroyed", true) || readDeclaredField(keys, "previous", true) != null) {
                throw new AssertionError("application keys still active after destroy");
            }
            for (String direction : new String[] { "read", "next", "write", "dummy" }) {
                Object material = readDeclaredField(keys, direction, true);
                assertErased((byte[]) readDeclaredField(material, "secret", true));
                assertErased((byte[]) readDeclaredField(material, "key", true));
                assertErased((byte[]) readDeclaredField(material, "iv", true));
            }
            assertErased((byte[]) readDeclaredField(keys, "readHp", true));
            assertErased((byte[]) readDeclaredField(keys, "writeHp", true));
        }

        private static void assertErased(byte[] key) {
            if (!Arrays.equals(key, new byte[key.length])) {
                throw new AssertionError("destroy left a QUIC-owned key nonzero");
            }
        }

        private static QuicApplicationKeys create(byte[] read, byte[] write) throws Exception {
            return new QuicApplicationKeys(QuicVersion.V1, read, write, System::nanoTime, new QuicAeadUsage());
        }

        private static void unchanged(byte[] read, byte[] originalRead, byte[] write, byte[] originalWrite) {
            if (!Arrays.equals(read, originalRead) || !Arrays.equals(write, originalWrite)) {
                throw new AssertionError("constructor modified caller-owned traffic secret");
            }
        }

    }

}
