/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.SwapFileByteBuf;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
public class StdioBackpressureTest {
    @TempDir
    Path directory;
    private final NetConfig                         settings = new NetConfig();
    private final List<SwapFileByteBuf>             spools   = new ArrayList<>();
    private final CountDownLatch                    paused   = new CountDownLatch(1);
    private final CountDownLatch                    resume   = new CountDownLatch(1);
    private final ByteArrayOutputStream             stdout   = new ByteArrayOutputStream();
    private final ByteArrayOutputStream             stderr   = new ByteArrayOutputStream();
    private final CompletableFuture<StdioExitEvent> exit     = new CompletableFuture<>();

    private final CountDownLatch otherDelivered = new CountDownLatch(1);
    private       Boolean        blockStderr;

    private StdioChannel start(NetManager manager, int limit, int threshold, boolean merged) throws Exception {
        var config = new StdioSoConfig();
        config.setSoRcvBuf(4096);
        config.setRedirectErrorStream(merged);
        config.setSwapEnabled(limit > 0);
        config.setSwapMemoryThreshold(threshold);
        if (limit > 0) {
            config.setSwapMaxBytes(limit);
        }
        manager.subscribe(PlayLoad::isInbound, event -> {
            if (event.getError() != null) {
                this.exit.completeExceptionally(event.getError());
            } else if (event.getData() instanceof ByteBuf data) {
                try {
                    boolean error = event.getSource() instanceof StdioErrorChannel;
                    boolean blocked = this.blockStderr == null || this.blockStderr == error;
                    if (blocked) {
                        this.paused.countDown();
                        if (!this.resume.await(12, TimeUnit.SECONDS)) {
                            this.exit.completeExceptionally(new AssertionError("consumer did not resume"));
                        }
                    }
                    var output = error ? this.stderr : this.stdout;
                    output.writeBytes(data.asByteArray());
                    if (!blocked && output.size() == 16384) {
                        this.otherDelivered.countDown();
                    }
                } catch (InterruptedException error) {
                    this.exit.completeExceptionally(error);
                    Thread.currentThread().interrupt();
                } finally {
                    data.release();
                }
            }
        });
        manager.subscribeEvent(PlayLoad::isEvent, event -> {
            if (event.getEvent().getData() instanceof StdioExitEvent status) {
                this.exit.complete(status);
            }
        });
        String binary = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classes = Path.of(Flood.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        var command = new StdioSocketAddress(binary, "-cp", classes, Flood.class.getName(), this.directory.toString());
        return (StdioChannel) manager.connectSync(command, ctx -> {
        }, config);
    }

    private NetManager manager() {
        this.settings.setPendingEventLimit(2);
        this.settings.setTaskThreads(4);
        this.settings.setBufAllocator(new BasicByteBufAllocator(false, 4096, 4096) {
            @Override
            public boolean isDirect() {
                return false;
            }

            @Override
            public ByteBuffer jvmBuffer(int capacity) {
                return ByteBuffer.allocate(capacity);
            }

            @Override
            public ByteBuf swapFile(int threshold, int segment) {
                var spool = (SwapFileByteBuf) super.swapFile(threshold, segment);
                spools.add(spool);
                return spool;
            }
        });
        return new NetManager(this.settings);
    }

    @ParameterizedTest
    @CsvSource({ "0,false", "0,true", "16384,false", "16384,true", "997,false" })
    void boundedPipesResumeWithoutLossOrReordering(int limit, boolean merged) throws Exception {
        try (NetManager manager = this.manager()) {
            StdioChannel channel = this.start(manager, limit, 512, merged);
            try {
                assertTrue(this.paused.await(5, TimeUnit.SECONDS));
                assertFalse(this.exit.isDone());
                assertEquals(limit == 0 ? 0 : merged ? 1 : 2, this.spools.size());
                assertTrue(channel.signal(ProcessSignal.CHECK));
                assertFalse(this.awaitProduced(250));
            } finally {
                this.resume.countDown();
            }
            channel.shutdownOutput().get(5, TimeUnit.SECONDS);
            this.verifyOutput(merged);
        }
        assertEquals(0, this.settings.getBufAllocator().metric().totalActiveAllocations());
    }

    @ParameterizedTest
    @CsvSource({ "false,512", "true,512", "false,2097152" })
    void largeSpoolsKeepReadingUntilDrain(boolean merged, int threshold) throws Exception {
        List<File> files = new ArrayList<>();
        try (NetManager manager = this.manager()) {
            StdioChannel channel = this.start(manager, 2 * 1024 * 1024, threshold, merged);
            try {
                assertTrue(this.paused.await(5, TimeUnit.SECONDS));
                assertTrue(this.awaitProduced(6000));
                assertEquals(merged ? 1 : 2, this.spools.size());
                for (var spool : this.spools) {
                    assertEquals(threshold == 512, spool.isFileMode());
                    if (spool.isFileMode()) {
                        assertTrue(spool.getTempFile().exists());
                        files.add(spool.getTempFile());
                    }
                }
                assertEquals(files.size(), files.stream().distinct().count());
            } finally {
                this.resume.countDown();
            }
            channel.close().get(8, TimeUnit.SECONDS);
            this.verifyOutput(merged);
        }
        for (var file : files) {
            assertFalse(file.exists());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void forceCloseReleasesPausedSpoolsBeforeConsumerReturns(boolean merged) throws Exception {
        try (NetManager manager = this.manager()) {
            StdioChannel channel = this.start(manager, 2 * 1024 * 1024, 512, merged);
            try {
                assertTrue(this.paused.await(5, TimeUnit.SECONDS));
                assertTrue(this.awaitProduced(6000));
                List<File> files = this.spools.stream().map(SwapFileByteBuf::getTempFile).toList();
                assertEquals(merged ? 1 : 2, files.size());
                assertTrue(files.stream().allMatch(File::exists));
                assertTrue(channel.signal(ProcessSignal.CHECK));
                channel.closeNow();
                assertTrue(files.stream().noneMatch(File::exists));
            } finally {
                this.resume.countDown();
            }
            channel.close().get(3, TimeUnit.SECONDS);
            assertFalse(channel.signal(ProcessSignal.CHECK));
        }
        assertEquals(0, this.settings.getBufAllocator().metric().totalActiveAllocations());
    }

    @ParameterizedTest
    @CsvSource({ "false,0", "true,0", "false,16384", "true,16384" })
    void pausedPipeDoesNotStarveOtherPipeOrSignalDelivery(boolean blockStderr, int limit) throws Exception {
        this.blockStderr = blockStderr;
        if (blockStderr) {
            Files.createFile(this.directory.resolve("reverse"));
        }
        Files.createFile(this.directory.resolve("independent"));
        try (NetManager manager = this.manager()) {
            StdioChannel channel = this.start(manager, limit, 512, false);
            try {
                assertTrue(this.paused.await(5, TimeUnit.SECONDS));
                var blocked = blockStderr ? channel.getStderr() : channel;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!blocked.isReadBackpressured() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertTrue(blocked.isReadBackpressured());
                if (limit > 0) {
                    this.awaitFull(this.spools.get(blockStderr ? 1 : 0));
                }
                Files.createFile(this.directory.resolve("write-other"));
                assertTrue(this.otherDelivered.await(5, TimeUnit.SECONDS));
                assertTrue(channel.signal(ProcessSignal.KILL));
                assertThrows(TimeoutException.class, () -> this.exit.get(100, TimeUnit.MILLISECONDS));
            } finally {
                this.resume.countDown();
            }
            var exit = this.exit.get(5, TimeUnit.SECONDS);
            assertEquals(channel.getPid(), exit.getPid());
            assertTrue((blockStderr ? this.stderr : this.stdout).size() > 0);
            assertArrayEquals(new byte[16384], (blockStderr ? this.stdout : this.stderr).toByteArray());
            channel.close().get(3, TimeUnit.SECONDS);
        }
        assertEquals(0, this.settings.getBufAllocator().metric().totalActiveAllocations());
    }

    private void awaitFull(SwapFileByteBuf spool) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (spool.readableBytes() < 16384 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(16384, spool.readableBytes());
        assertTrue(spool.isFileMode());
    }

    private boolean awaitProduced(long milliseconds) throws InterruptedException {
        Path marker = this.directory.resolve("done");
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(milliseconds);
        while (!Files.exists(marker) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        return Files.exists(marker);
    }

    private void verifyOutput(boolean merged) throws Exception {
        assertEquals(0, this.exit.get(8, TimeUnit.SECONDS).getExitCode());
        var expectedOut = new ByteArrayOutputStream();
        var expectedErr = new ByteArrayOutputStream();
        new Flood().write(expectedOut, merged ? expectedOut : expectedErr);
        assertArrayEquals(expectedOut.toByteArray(), this.stdout.toByteArray());
        assertArrayEquals(expectedErr.toByteArray(), this.stderr.toByteArray());
    }

    public static class Flood {
        public static void main(String[] args) throws Exception {
            if (Files.exists(Path.of(args[0], "independent"))) {
                boolean reverse = Files.exists(Path.of(args[0], "reverse"));
                var slow = reverse ? System.err : System.out;
                var fast = reverse ? System.out : System.err;
                Thread writer = new Thread(() -> slow.writeBytes(new byte[1024 * 1024]));
                writer.start();
                while (!Files.exists(Path.of(args[0], "write-other"))) {
                    Thread.sleep(5);
                }
                fast.write(new byte[16384]);
                fast.flush();
                writer.join();
                System.in.read();
                return;
            }
            new Flood().write(System.out, System.err);
            System.out.flush();
            System.err.flush();
            Files.createFile(Path.of(args[0], "done"));
            System.in.read();
        }

        void write(OutputStream output, OutputStream error) throws Exception {
            Random random = new Random(13579);
            byte[] bytes = new byte[8192];
            for (int i = 0; i < 64; i++) {
                random.nextBytes(bytes);
                output.write(bytes);
                random.nextBytes(bytes);
                error.write(bytes);
            }
        }
    }
}
