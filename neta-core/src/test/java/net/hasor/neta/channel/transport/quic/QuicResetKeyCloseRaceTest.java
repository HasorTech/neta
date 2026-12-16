/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.File;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.*;
import java.security.spec.AlgorithmParameterSpec;
import java.util.Arrays;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.MacSpi;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicResetKeyCloseRaceTest {
    @Test
    @Timeout(25)
    void closeWaitsForInFlightResetToken(@TempDir Path directory) throws Exception {
        String classpath = Stream.of(Probe.class, QuicAsyncServerChannel.class, ThreadUtils.class).map(type -> {
            try {
                return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }).distinct().collect(Collectors.joining(File.pathSeparator));
        Path log = directory.resolve("reset-key-race.log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", classpath, Probe.class.getName()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(20, TimeUnit.SECONDS), "reset key probe timed out");
            assertEquals(0, process.exitValue(), Files.readString(log));
            assertTrue(Files.readString(log).contains("RESET_CLOSE_RACE_OK"));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(3, TimeUnit.SECONDS);
            }
        }
    }

    /** Keeps the blocking provider private to this subprocess. */
    public static final class Probe {
        public static void main(String[] args) throws Exception {
            SoContextService context = WriteRetryTestHelper.createContextService();
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try (DatagramChannel socket = DatagramChannel.open()) {
                socket.bind(new InetSocketAddress("127.0.0.1", 0));
                QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), socket, context, socket.getLocalAddress(), new QuicSoConfig());
                byte[] key = QuicCleanupPeerSupport.resetTokenKey(listener);
                byte[] cid = { 1, 2, 3, 4, 5, 6, 7, 8 };
                byte[] expected = listener.computeStatelessResetToken(cid);

                BlockingMac.delegateProvider = Mac.getInstance("HmacSHA256").getProvider();
                if (Security.insertProviderAt(new BlockingProvider(), 1) != 1) {
                    throw new AssertionError("blocking provider was not installed");
                }
                Future<byte[]> deriving = executor.submit(() -> listener.computeStatelessResetToken(cid));
                if (!BlockingMac.entered.await(3, TimeUnit.SECONDS)) {
                    throw new AssertionError("HMAC was not entered");
                }
                CountDownLatch closeStarted = new CountDownLatch(1);
                Future<?> close = executor.submit(() -> {
                    closeStarted.countDown();
                    try {
                        listener.close();
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                });
                if (!closeStarted.await(3, TimeUnit.SECONDS)) {
                    throw new AssertionError("close did not start");
                }
                boolean waited = false;
                try {
                    close.get(200, TimeUnit.MILLISECONDS);
                } catch (TimeoutException expectedTimeout) {
                    waited = true;
                }
                if (!waited) {
                    throw new AssertionError("close returned while reset-token HMAC was in flight");
                }
                BlockingMac.release.countDown();
                if (!Arrays.equals(expected, deriving.get(3, TimeUnit.SECONDS))) {
                    throw new AssertionError("in-flight reset token changed during close");
                }
                close.get(3, TimeUnit.SECONDS);
                if (!Arrays.equals(key, new byte[key.length])) {
                    throw new AssertionError("reset token key was not erased");
                }
                try {
                    listener.computeStatelessResetToken(cid);
                    throw new AssertionError("closed listener accepted token derivation");
                } catch (IllegalStateException expectedClosed) {
                    // Token derivation is unavailable after listener closure.
                }
                System.out.println("RESET_CLOSE_RACE_OK");
            } finally {
                BlockingMac.release.countDown();
                executor.shutdownNow();
                context.shutdown();
            }
        }
    }

    public static final class BlockingProvider extends Provider {
        public BlockingProvider() {
            super("NetaResetCloseTest", "1", "Isolated reset-token close test");
            put("Mac.HmacSHA256", BlockingMac.class.getName());
        }
    }

    public static final class BlockingMac extends MacSpi {
        private static       Provider       delegateProvider;
        private static final CountDownLatch entered = new CountDownLatch(1);
        private static final CountDownLatch release = new CountDownLatch(1);
        private final        Mac            delegate;

        public BlockingMac() throws Exception {
            this.delegate = Mac.getInstance("HmacSHA256", delegateProvider);
        }

        @Override
        protected int engineGetMacLength() {
            return this.delegate.getMacLength();
        }

        @Override
        protected void engineInit(Key key, AlgorithmParameterSpec parameters) throws InvalidKeyException, InvalidAlgorithmParameterException {
            this.delegate.init(key, parameters);
        }

        @Override
        protected void engineUpdate(byte value) {
            this.delegate.update(value);
        }

        @Override
        protected void engineUpdate(byte[] input, int offset, int length) {
            this.delegate.update(input, offset, length);
        }

        @Override
        protected byte[] engineDoFinal() {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new ProviderException("HMAC was not released");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new ProviderException(interrupted);
            }
            return this.delegate.doFinal();
        }

        @Override
        protected void engineReset() {
            this.delegate.reset();
        }
    }
}
