/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.File;
import java.lang.ref.Reference;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ResourceLeakDetector;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class QuicFrameOwnershipTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void successfulControlsLeaveNoTemporaryBuffers() throws Exception {
        runProbe("success");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedControlsLeaveNoTemporaryBuffers() throws Exception {
        runProbe("rejected");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void automaticAckAndPingLeaveNoTemporaryBuffers() throws Exception {
        runProbe("automatic");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedControlsLeaveNoTemporaryBuffers() throws Exception {
        runProbe("closed");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedUdpSendLeavesNoTemporaryBuffers() throws Exception {
        runProbe("io-failure");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamControlsAndFinLeaveNoTemporaryBuffers() throws Exception {
        runProbe("stream");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void recoveryPayloadIsIndependentOfCallerArray() throws Exception {
        runProbe("snapshot");
    }

    private void runProbe(String mode) throws Exception {
        Path log = Files.createTempFile("neta-quic-ownership-", ".log");
        String classpath = Stream.of(QuicFrameOwnershipTest.class, ByteBuf.class, BasicFuture.class).map(type -> {
            try {
                return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }).distinct().collect(Collectors.joining(File.pathSeparator));
        Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Dneta.bytebuf.leakDetection=paranoid", "-cp", classpath, Probe.class.getName(), mode).redirectErrorStream(true).redirectOutput(log.toFile()).start();

        try {
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "ownership probe did not exit");
            assertEquals(0, child.exitValue(), Files.readString(log));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(3, TimeUnit.SECONDS);
            }
            Files.deleteIfExists(log);
        }
    }

    public static final class Probe {
        private static final String COLLECTION_CONTROL = "QuicOwnershipCollectionControl";

        public static void main(String[] args) throws Throwable {
            if (ResourceLeakDetector.getLevel() != ResourceLeakDetector.Level.PARANOID) {
                throw new AssertionError("all allocations must be tracked");
            }

            LeakLog leakLog = new LeakLog();
            Logger logger = Logger.getLogger(ResourceLeakDetector.class.getName());
            logger.setLevel(Level.ALL);
            logger.setUseParentHandlers(false);
            logger.addHandler(leakLog);
            try {
                exercise(args[0]);
                assertReleased(leakLog);
            } finally {
                logger.removeHandler(leakLog);
            }
        }

        private static void exercise(String mode) throws Throwable {
            SoContextService context = WriteRetryTestHelper.createContextService();
            try (DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
                local.bind(new InetSocketAddress("127.0.0.1", 0));
                peer.bind(new InetSocketAddress("127.0.0.1", 0));
                QuicSoConfig config = new QuicSoConfig();
                QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
                if (!StringUtils.equals(mode, "rejected")) {
                    handshake.initiateClientHandshake(peer.getLocalAddress());
                    QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
                    response.scid = new byte[8];
                    response.payload = new byte[0];
                    handshake.processClientInitialResponse(response);
                }
                QuicInitConfigData init = handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress());
                QuicChannelAsync transport = new QuicChannelAsync(init, local, config, context, c -> {
                }, null, handshake);
                QuicChannel channel = new QuicChannel(transport);
                ByteBuf.wrap(new byte[1]).release();
                if (StringUtils.equals(mode, "closed")) {
                    transport.close();
                }
                if (StringUtils.equals(mode, "io-failure")) {
                    local.close();
                }
                if (StringUtils.equals(mode, "automatic")) {
                    long beforePing = handshake.getLastSndAppPacketNumber();
                    channel.ping(1000);
                    if (handshake.getLastSndAppPacketNumber() <= beforePing) {
                        throw new AssertionError("PING was not built");
                    }

                    handshake.updateMaxAppPacketNumber(0);
                    transport.dispatchReceivedFrames(0, new byte[] { 1 });
                } else if (StringUtils.equals(mode, "stream")) {
                    transport.registerStreamState(0, true);
                    QuicStreamChannelAsync streamAsync = new QuicStreamChannelAsync(context.nextID(), 0, channel, context);
                    QuicStreamChannel stream = new QuicStreamChannel(channel, streamAsync, c -> {
                    }, 1000);
                    verifyStreamData(stream, new byte[] { 4, 5, 6 });
                    verifyControl("MAX_STREAM_DATA", () -> stream.sendMaxDataSize(2000), true);
                    verifyControl("stream RESET_STREAM", () -> stream.sendReset(0, 3), true);
                    verifyControl("stream STOP_SENDING", () -> stream.sendStop(0), true);
                    streamAsync.close();
                } else if (StringUtils.equals(mode, "snapshot")) {
                    transport.registerStreamState(0, true);
                    QuicStreamChannelAsync streamAsync = new QuicStreamChannelAsync(context.nextID(), 0, channel, context);
                    QuicStreamChannel stream = new QuicStreamChannel(channel, streamAsync, c -> {
                    }, 1000);
                    byte[] content = { 1, 2, 3 };
                    byte[] expected = { 0x0a, 0, 3, 1, 2, 3 };
                    verifyStreamData(stream, content);
                    Arrays.fill(content, (byte) 0);
                    QuicSentPacketTracker tracker = handshake.getSentPacketTracker();
                    if (!Arrays.equals(expected, tracker.getProbePayload(QuicSentPacketTracker.APPLICATION))) {
                        throw new AssertionError("caller mutation changed recovery bytes");
                    }
                } else {
                    boolean success = StringUtils.equals(mode, "success");
                    verifyControl("MAX_DATA", () -> channel.sendMaxDataSize(channel.getMaxDataSize() + 1), success);
                    verifyControl("PATH_CHALLENGE", () -> channel.pathChallenge(), success);
                    verifyControl("MAX_STREAMS_BIDI", () -> channel.upgradeBidiStreams(1), success);
                    verifyControl("MAX_STREAMS_UNI", () -> channel.upgradeUniStreams(1), success);
                    verifyControl("RESET_STREAM", () -> channel.sendReset(0, 0, 0), success);
                    verifyControl("STOP_SENDING", () -> channel.sendStop(0, 0), success);
                }
                transport.close();
            } finally {
                context.shutdown();
            }
        }

        private static void verifyStreamData(QuicStreamChannel stream, byte[] content) throws Throwable {
            if (stream.sendRawData(content).get(2, TimeUnit.SECONDS) != stream.getParent()) {
                throw new AssertionError("STREAM returned an unexpected channel");
            }

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (stream.getPendingSendBytes() != 0 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            if (stream.getPendingSendBytes() != 0) {
                throw new AssertionError("STREAM send resources were not released");
            }
        }

        private static void verifyControl(String name, Supplier<Future<QuicChannel>> operation, boolean success) {
            Future<QuicChannel> result = operation.get();
            if (!result.isDone() || (result.getCause() == null) != success) {
                throw new AssertionError(name + " unexpected send outcome", result.getCause());
            }
        }

        private static void assertReleased(LeakLog leakLog) throws InterruptedException {
            armCollectionControl();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!leakLog.controlReported && System.nanoTime() < deadline) {
                drainLeakReports();
            }
            if (!leakLog.controlReported) {
                throw new AssertionError("the paranoid leak detector did not report the collection control");
            }

            // The reference handler can enqueue unrelated phantoms after the control reference.
            for (int i = 0; i < 4; i++) {
                drainLeakReports();
            }
            synchronized (leakLog) {
                if (!leakLog.failures.isEmpty()) {
                    throw new AssertionError(String.join("\n", leakLog.failures));
                }
            }
        }

        private static void armCollectionControl() {
            Object referent = new Object();
            new ResourceLeakDetector<>(COLLECTION_CONTROL).open(referent);
            Reference.reachabilityFence(referent);
        }

        private static void drainLeakReports() throws InterruptedException {
            System.gc();
            Thread.sleep(20);
            ByteBuf.wrap(new byte[1]).release();
        }

        private static final class LeakLog extends Handler {
            private final    List<String> failures = new ArrayList<>();
            private volatile boolean      controlReported;

            @Override
            public synchronized void publish(LogRecord record) {
                String message = record.getMessage();
                if (message.startsWith("LEAK: " + COLLECTION_CONTROL + ".release()")) {
                    this.controlReported = true;
                } else if (message.startsWith("LEAK:")) {
                    this.failures.add(message);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        }
    }
}
