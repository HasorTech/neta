/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
public class StdioChannelTest {
    private final StdioSoConfig                     config = new StdioSoConfig();
    private final ByteArrayOutputStream             out    = new ByteArrayOutputStream();
    private final ByteArrayOutputStream             err    = new ByteArrayOutputStream();
    private final CompletableFuture<StdioExitEvent> exit   = new CompletableFuture<>();
    private final AtomicInteger                     exits  = new AtomicInteger();

    private StdioChannel connect(NetManager manager, String mode) throws Exception {
        return this.connect(manager, this.command(mode));
    }

    private StdioSocketAddress command(String mode) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classes = Path.of(Child.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        return new StdioSocketAddress(java, "-cp", classes, Child.class.getName(), mode, "a b");
    }

    private StdioChannel connect(NetManager manager, StdioSocketAddress address) throws Exception {
        this.config.setStderrInitializer(ctx -> ctx.getChannel().subscribe(PlayLoad::isInbound, p -> this.collect(p, this.err)));
        return (StdioChannel) manager.connectSync(address, ctx -> {
            ctx.getChannel().subscribe(PlayLoad::isInbound, p -> this.collect(p, this.out));
            ctx.getChannel().subscribeEvent(p -> {
                if (p.getEvent().getData() instanceof StdioExitEvent status) {
                    this.exits.incrementAndGet();
                    this.exit.complete(status);
                }
            });
        }, this.config);
    }

    private void collect(PlayLoad payload, ByteArrayOutputStream output) {
        if (payload.getData() instanceof ByteBuf data) {
            try {
                output.writeBytes(data.asByteArray());
            } finally {
                data.release();
            }
        }
    }

    @Test
    void closingReadOnlyStderrKeepsProcessAndStdoutAlive() throws Exception {
        try (NetManager manager = new NetManager()) {
            var channel = this.connect(manager, "discard");
            var error = channel.getStderr();
            assertSame(channel, error.getParent());
            assertNotEquals(channel.getChannelId(), error.getChannelId());
            assertSame(error, manager.findChannel(error.getChannelId()));
            assertTrue(error.isOutputClosed());
            error.close().get(3, TimeUnit.SECONDS);
            assertNull(manager.findChannel(error.getChannelId()));
            channel.sendData(ByteBuf.wrap(new byte[] { 1 })).get(3, TimeUnit.SECONDS);
            assertEquals(0, this.exit.get(6, TimeUnit.SECONDS).getExitCode());
            assertEquals("ok", this.out.toString());
            assertEquals(0, this.err.size());
        }
    }

    @Test
    void bothInputEndsPrecedeExitAndParentClose() throws Exception {
        var order = new CopyOnWriteArrayList<String>();
        try (NetManager manager = new NetManager()) {
            manager.subscribeEvent(PlayLoad::isEvent, p -> {
                if (p.getEvent().getData() instanceof SoInputCloseEvent) {
                    order.add(p.getSource() instanceof StdioErrorChannel ? "stderr" : "stdout");
                } else if (p.getEvent().getData() instanceof StdioExitEvent) {
                    order.add(p.getSource().isClose() ? "closed" : "exit");
                }
            });
            var channel = this.connect(manager, "echo");
            channel.sendData(ByteBuf.wrap(new byte[] { 42 })).get(3, TimeUnit.SECONDS);
            channel.close().get(6, TimeUnit.SECONDS);
            assertEquals(3, order.size(), order.toString());
            assertTrue(order.contains("stderr") && order.contains("stdout"));
            assertEquals("exit", order.get(2));
            assertEquals(1, this.exits.get());
            assertTrue(channel.getStderr().isClose());
            assertArrayEquals(new byte[] { 42 }, this.out.toByteArray());
            assertEquals("end", this.err.toString());
        }
    }

    @Test
    void processEndpointRejectsBind() throws Exception {
        try (NetManager manager = new NetManager()) {
            var address = this.command("echo");
            assertThrows(UnsupportedOperationException.class, () -> manager.bind(address, ctx -> {
                fail("A process cannot accept inbound connections");
            }, this.config));
        }
    }

    @Test
    void separatePipesAndNormalExit(@TempDir Path directory) throws Exception {
        this.config.setWorkingDirectory(directory.toFile());
        this.config.setEnvironment(Map.of("NETA_CHILD_VAR", "env"));
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "env");
            StdioExitEvent message = this.exit.get(8, TimeUnit.SECONDS);
            assertEquals("a b:env:" + directory.toRealPath(), this.out.toString());
            assertEquals("err", this.err.toString());
            assertTrue(message.isNormalExit());
            assertEquals(7, message.getExitCode());
            assertNull(message.getSignal());
            assertEquals(channel.getPid(), message.getPid());
            channel.close().get(3, TimeUnit.SECONDS);
            assertFalse(channel.signal(ProcessSignal.CHECK));
        }
    }

    @Test
    void exitCallbackCannotEnqueueStdinAfterTheChildIsGone() throws Exception {
        var rejected = new CompletableFuture<Boolean>();
        try (NetManager manager = new NetManager()) {
            manager.subscribeEvent(p -> p.getEvent().getData() instanceof StdioExitEvent, p -> {
                StdioChannel channel = (StdioChannel) p.getSource();
                ByteBuf value = ByteBuf.wrap(new byte[] { 1 });
                var send = channel.sendData(value);
                if (send.isDone() && send.getCause() != null) {
                    value.release();
                    rejected.complete(channel.isOutputClosed());
                } else {
                    rejected.complete(false);
                }
            });
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            var channel = manager.connectSync(new StdioSocketAddress(java, "-version"), ctx -> {
            }, this.config);
            assertTrue(rejected.get(5, TimeUnit.SECONDS));
            channel.close().get(3, TimeUnit.SECONDS);
            assertEquals(0, channel.getPendingSendBytes());
        }
    }

    @Test
    void mergeStderrIntoStdout() throws Exception {
        this.config.setRedirectErrorStream(true);
        try (NetManager manager = new NetManager()) {
            assertNull(this.connect(manager, "env").getStderr());
            assertEquals(7, this.exit.get(8, TimeUnit.SECONDS).getExitCode());
            assertTrue(this.out.toString().endsWith("err"));
            assertEquals(0, this.err.size());
        }
    }

    @Test
    void drainStdinAndBothOutputPipesBeforeGracefulClose() throws Exception {
        this.config.setSwapEnabled(true);
        this.config.setSwapMemoryThreshold(1024);
        this.config.setSwapMaxBytes(65536);
        byte[] content = new byte[10 * 1024 * 1024];
        Arrays.fill(content, (byte) 42);
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "echo");
            assertTrue(channel.signal(ProcessSignal.CHECK));
            assertTrue(channel.getProcessInfo().isAlive());
            var send = channel.sendData(ByteBuf.wrap(content));
            channel.close().get(15, TimeUnit.SECONDS);
            send.get(1, TimeUnit.SECONDS);
            assertEquals(0, this.exit.get(1, TimeUnit.SECONDS).getExitCode());
            assertArrayEquals(content, this.out.toByteArray());
            assertEquals("end", this.err.toString());
            assertEquals(0, channel.getPendingSendBytes());
        }
    }

    @Test
    void closeDuringStdinCopyDiscardsBytesAndReleasesMessage() throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "echo");
            var payload = new ByteBufProxy(ByteBuf.wrap(new byte[] { 42 })) {
                @Override
                public int readBuffer(ByteBuffer target) {
                    int count = super.readBuffer(target);
                    channel.closeNow();
                    return count;
                }
            };

            var send = channel.sendData(payload);
            assertThrows(ExecutionException.class, () -> send.get(3, TimeUnit.SECONDS));
            assertTrue(channel.isClose());
            assertEquals(0, channel.getSndBytes());
            // 发送结果先通知调用方，再释放消息并扣减队列字节数。
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (channel.getPendingSendBytes() != 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(0, channel.getPendingSendBytes());
            assertEquals(0, payload.refCnt());
            this.awaitReaped(channel);
        }
    }

    @Test
    void killDoesNotWaitForBlockedStdin() throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "wait");
            var send = channel.sendData(ByteBuf.wrap(new byte[10 * 1024 * 1024]));
            assertThrows(TimeoutException.class, () -> send.get(200, TimeUnit.MILLISECONDS));
            assertTrue(channel.signal(ProcessSignal.KILL));
            var reason = this.exit.get(5, TimeUnit.SECONDS);
            if (ProcessSignal.TERM.isSupported()) {
                assertEquals(9, reason.getSignal());
            }
            assertThrows(ExecutionException.class, () -> send.get(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void startupDeadlineSkipsQueuedLaunch() throws Exception {
        NetConfig net = new NetConfig();
        net.setIoThreads(1);
        this.config.setConnectTimeoutMs(100);
        CompletableFuture<Void> unblock = new CompletableFuture<>();
        AtomicInteger launches = new AtomicInteger();
        this.config.setWorkingDirectory(new File(".") {
            @Override
            public String getAbsolutePath() {
                launches.incrementAndGet();
                return super.getAbsolutePath();
            }
        });
        try (NetManager manager = new NetManager(net)) {
            ExecutorService io = ((SoContextService) manager.getContext()).getIoExecutor();
            io.execute(unblock::join);
            try {
                var pending = manager.connectAsync(this.command("wait"), ctx -> {
                }, this.config);
                var failure = assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
                assertInstanceOf(SoConnectTimeoutException.class, failure.getCause());
            } finally {
                unblock.complete(null);
            }
            io.submit(() -> {
            }).get(5, TimeUnit.SECONDS);
            assertEquals(0, launches.get());
        }
    }

    @Test
    void startupDeadlineEndsBeforePipelineInitialization() throws Exception {
        this.config.setConnectTimeoutMs(500);
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        try (NetManager manager = new NetManager()) {
            var pending = manager.connectAsync(this.command("echo"), ctx -> {
                entered.complete(null);
                release.join();
            }, this.config);
            try {
                entered.get(5, TimeUnit.SECONDS);
                assertThrows(TimeoutException.class, () -> pending.get(700, TimeUnit.MILLISECONDS));
            } finally {
                release.complete(null);
            }
            pending.get(5, TimeUnit.SECONDS).close().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void lateProcessIsReapedWithoutInitializingChannel() throws Exception {
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Long> killed = new CompletableFuture<>();
        AtomicInteger initializations = new AtomicInteger();
        this.config.setConnectTimeoutMs(500);
        this.config.setWorkingDirectory(new File(".") {
            @Override
            public String getAbsolutePath() {
                entered.complete(null);
                release.join();
                return super.getAbsolutePath();
            }
        });
        this.config.setProcessTree((signal, process) -> {
            if (signal == ProcessSignal.KILL && process.isRoot()) {
                killed.complete(process.getPid());
            }
            return true;
        });
        try (NetManager manager = new NetManager()) {
            try {
                var pending = manager.connectAsync(this.command("wait"), ctx -> initializations.incrementAndGet(), this.config);
                entered.get(5, TimeUnit.SECONDS);
                var failure = assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
                assertInstanceOf(SoConnectTimeoutException.class, failure.getCause());
            } finally {
                release.complete(null);
            }
            long pid = killed.get(5, TimeUnit.SECONDS);
            var child = ProcessHandle.of(pid);
            if (child.isPresent()) {
                child.get().onExit().get(5, TimeUnit.SECONDS);
            }
            assertEquals(0, initializations.get());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, -1 })
    void nonPositiveDeadlineAllowsStartup(int timeout) throws Exception {
        this.config.setConnectTimeoutMs(timeout);
        try (NetManager manager = new NetManager()) {
            this.connect(manager, "echo").close().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void graceDeadlineUsesProcessSelector() throws Exception {
        this.config.setProcessExitTimeoutMs(100);
        CompletableFuture<Long> selected = new CompletableFuture<>();
        this.config.setProcessTree((signal, process) -> {
            if (signal == ProcessSignal.KILL) {
                selected.complete(process.getPid());
            }
            return true;
        });
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "wait");
            channel.close().get(6, TimeUnit.SECONDS);
            assertEquals(channel.getPid(), selected.get(1, TimeUnit.SECONDS));
            assertEquals(channel.getPid(), this.exit.get(1, TimeUnit.SECONDS).getPid());
        }
    }

    @Test
    void closeNowDiscardsPendingDataAndReapsChild() throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "wait");
            var send = channel.sendData(ByteBuf.wrap(new byte[1024 * 1024]));
            assertThrows(TimeoutException.class, () -> send.get(150, TimeUnit.MILLISECONDS));
            assertEquals(1024 * 1024, channel.getPendingSendBytes());
            channel.closeNow();
            assertThrows(ExecutionException.class, () -> send.get(2, TimeUnit.SECONDS));
            assertEquals(0, channel.getPendingSendBytes());
            this.awaitReaped(channel);
            assertFalse(this.exit.isDone());
        }
    }

    @Test
    void filterReceivesEachMemberAndCanExcludeTheRoot() throws Exception {
        this.config.setProcessTree((signal, member) -> signal != ProcessSignal.KILL || !member.isRoot());
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "tree");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
            while (channel.getProcessTree().size() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(2, channel.getProcessTree().size());
            assertTrue(channel.signal(ProcessSignal.KILL));
            assertEquals(0, this.exit.get(6, TimeUnit.SECONDS).getExitCode());
            assertEquals("child exited", this.out.toString());
        }
    }

    @Test
    void shutdownOutputStillDeliversResponseAndExit() throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "echo");
            assertInstanceOf(UnsupportedOperationException.class, channel.shutdownInput().getCause());
            channel.sendData(ByteBuf.wrap("hello".getBytes())).get(3, TimeUnit.SECONDS);
            channel.shutdownOutput().get(4, TimeUnit.SECONDS);
            ByteBuf data = ByteBuf.wrap(new byte[1]);
            try {
                assertInstanceOf(SoCloseException.class, channel.sendData(data).getCause());
            } finally {
                data.release();
            }
            assertEquals(0, this.exit.get(5, TimeUnit.SECONDS).getExitCode());
            assertEquals("hello", this.out.toString());
            assertEquals("end", this.err.toString());
        }
    }

    @ParameterizedTest
    @EnabledOnOs(OS.LINUX)
    @ValueSource(strings = { "tree", "root", "descendant" })
    void stopAndContinueOnlySelectedProcesses(String scope) throws Exception {
        if (scope.equals("root")) {
            this.config.setProcessTree(false);
        } else if (scope.equals("descendant")) {
            this.config.setProcessTree((signal, member) -> !member.isRoot());
        }
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "tree");
            ProcessHandle root = ProcessHandle.of(channel.getPid()).orElseThrow();
            ProcessHandle nested = this.awaitChild(root);
            try {
                var members = channel.getProcessTree();
                assertEquals(scope.equals("root") ? 1 : 2, members.size());
                var info = members.get(0);
                assertTrue(info.isRoot());
                assertEquals(root.pid(), info.getPid());
                assertEquals(ProcessHandle.current().pid(), info.getParentPid());
                assertTrue(info.getThreads() > 0);
                assertTrue(info.getOpenDescriptors() > 0);
                assertTrue(info.getPeakResidentBytes() >= info.getResidentBytes());
                if (members.size() > 1) {
                    assertFalse(members.get(1).isRoot());
                    assertEquals(nested.pid(), members.get(1).getPid());
                    assertEquals(root.pid(), members.get(1).getParentPid());
                }
                assertTrue(channel.signal(ProcessSignal.STOP));
                this.awaitStopped(root, !scope.equals("descendant"));
                this.awaitStopped(nested, !scope.equals("root"));
                assertTrue(channel.signal(ProcessSignal.CONT));
                this.awaitStopped(root, false);
                this.awaitStopped(nested, false);
            } finally {
                channel.signal(ProcessSignal.CONT);
                nested.destroyForcibly();
            }
            assertEquals(0, this.exit.get(6, TimeUnit.SECONDS).getExitCode());
            channel.close().get(3, TimeUnit.SECONDS);
            assertTrue(channel.getProcessTree().isEmpty());
            assertFalse(channel.getProcessInfo().isAlive());
        }
    }

    private ProcessHandle awaitChild(ProcessHandle root) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            try (var children = root.children()) {
                var child = children.findFirst();
                if (child.isPresent()) {
                    return child.get();
                }
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        return fail("no descendant for " + root.pid());
    }

    private void awaitStopped(ProcessHandle member, boolean expected) throws Exception {
        Path status = Path.of("/proc", Long.toString(member.pid()), "status");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        do {
            if (Files.readString(status).contains("State:\tT") == expected) {
                return;
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        fail("unexpected process state for " + member.pid());
    }

    @ParameterizedTest
    @EnabledOnOs(OS.LINUX)
    @CsvSource({ "HUP,1", "INT,2", "KILL,9", "PIPE,13", "TERM,15" })
    void signalExitReportedExactlyOnce(ProcessSignal signal, int number) throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, new StdioSocketAddress("sleep", "20"));
            assertTrue(channel.signal(signal));
            var status = this.exit.get(5, TimeUnit.SECONDS);
            assertNull(status.getExitCode());
            assertEquals(number, status.getSignal());
            assertFalse(status.isNormalExit());
            assertNotEquals(Boolean.TRUE, status.isCoreDumped());
            assertTrue(status.getElapsedMillis() >= 0);
            channel.close().get(3, TimeUnit.SECONDS);
            assertEquals(1, this.exits.get());
        }
    }

    @Test
    void selectorCanRetainRootAfterGracePeriod() throws Exception {
        this.config.setProcessTree((signal, member) -> false);
        this.config.setProcessExitTimeoutMs(0);
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "wait");
            ProcessHandle root = ProcessHandle.of(channel.getPid()).orElseThrow();
            try {
                assertFalse(channel.signal(ProcessSignal.KILL));
                var close = channel.close();
                assertSame(close, channel.close());
                close.get(3, TimeUnit.SECONDS);
                assertTrue(root.isAlive());
                assertFalse(this.exit.isDone());
            } finally {
                root.destroyForcibly();
                root.onExit().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void bothOutputPipesCanReachEofBeforeStdinAndExit() throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "closedPipes");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (this.out.size() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals("ready", this.out.toString());
            assertFalse(this.exit.isDone());
            channel.sendData(ByteBuf.wrap(new byte[] { 23 })).get(3, TimeUnit.SECONDS);
            assertEquals(23, this.exit.get(5, TimeUnit.SECONDS).getExitCode());
            channel.close().get(3, TimeUnit.SECONDS);
            assertEquals(1, this.exits.get());
        }
    }

    @Test
    void closedStdinFailsWriteButDrainsBothPipesAndExit() throws Exception {
        try (NetManager manager = new NetManager()) {
            StdioChannel channel = this.connect(manager, "refuseInput");
            var send = channel.sendData(ByteBuf.wrap(new byte[2 * 1024 * 1024]));
            assertThrows(ExecutionException.class, () -> send.get(5, TimeUnit.SECONDS));
            assertEquals(0, this.exit.get(5, TimeUnit.SECONDS).getExitCode());
            assertEquals("response", this.out.toString());
            assertEquals("diagnostic", this.err.toString());
            assertEquals(0, channel.getPendingSendBytes());
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void lookupUsesChildPathAndPassesArgumentsLiterally(@TempDir Path directory) throws Exception {
        Path bin = Files.createDirectory(directory.resolve("test bin"));
        Path executable = Files.createSymbolicLink(bin.resolve("java"), Path.of(System.getProperty("java.home"), "bin", "java"));
        this.config.setWorkingDirectory(directory.toFile());
        this.config.setEnvironment(Map.of("PATH", "missing:test bin"));
        String classes = Path.of(Child.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        var command = new StdioSocketAddress("java", "-cp", classes, Child.class.getName(), "args", //
                "", "$HOME", "a b", "x\"y", "中文");
        try (NetManager manager = new NetManager()) {
            this.connect(manager, command);
            assertEquals(0, this.exit.get(5, TimeUnit.SECONDS).getExitCode());
            assertEquals("[][$HOME][a b][x\"y][中文]", this.out.toString());
        } finally {
            Files.deleteIfExists(executable);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void cancelledConnectReapsChildAndUnregistersPartiallyInitializedChannel(boolean duringStderrInit) throws Exception {
        var launched = new CompletableFuture<StdioChannel>();
        var resume = new CountDownLatch(1);
        var closed = new CountDownLatch(1);
        try (NetManager manager = new NetManager()) {
            var errorClosed = new CompletableFuture<Long>();
            ProtoInitializer block = ctx -> {
                StdioChannel channel;
                if (ctx.getChannel() instanceof StdioErrorChannel error) {
                    channel = error.getParent();
                    error.onClose(c -> errorClosed.complete(error.getChannelId()));
                } else {
                    channel = (StdioChannel) ctx.getChannel();
                }
                channel.onClose(c -> closed.countDown());
                launched.complete(channel);
                try {
                    if (!resume.await(6, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("initializer was not released");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            };
            if (duringStderrInit) {
                this.config.setStderrInitializer(block);
            }
            var pending = manager.connectAsync(this.command("wait"), duringStderrInit ? ctx -> {
            } : block, this.config);
            StdioChannel channel;
            try {
                channel = launched.get(5, TimeUnit.SECONDS);
                assertTrue(channel.signal(ProcessSignal.CHECK));
                assertTrue(pending.cancel(false));
            } finally {
                resume.countDown();
            }
            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertTrue(pending.isCancelled());
            if (duringStderrInit) {
                assertNull(manager.findChannel(errorClosed.get(3, TimeUnit.SECONDS)));
            }
            assertNull(manager.findChannel(channel.getChannelId()));
            this.awaitReaped(channel);
        }
    }

    @Test
    void blockedStdinTimeoutFailsQueuedWritesAndReapsProcess() throws Exception {
        this.config.setSoWriteTimeoutMs(300);
        try (NetManager manager = new NetManager()) {
            var channel = this.connect(manager, "wait");
            ByteBuf body = ByteBuf.wrap(new byte[2 * 1024 * 1024]);
            ByteBuf tail = ByteBuf.wrap(new byte[8]);
            var first = channel.sendData(body);
            var last = channel.sendData(tail);
            var failed = assertThrows(ExecutionException.class, () -> first.get(4, TimeUnit.SECONDS));
            assertInstanceOf(SoWriteTimeoutException.class, failed.getCause());
            assertThrows(ExecutionException.class, () -> last.get(3, TimeUnit.SECONDS));
            channel.close().get(3, TimeUnit.SECONDS);
            assertEquals(0, channel.getPendingSendBytes());
            assertEquals(0, body.refCnt());
            assertEquals(0, tail.refCnt());
            this.awaitReaped(channel);
        }
    }

    @Test
    void forceCloseCanInterruptGracefulDrainBeforeProcessDeadlineStarts() throws Exception {
        this.config.setProcessExitTimeoutMs(0);
        try (NetManager manager = new NetManager()) {
            var channel = this.connect(manager, "wait");
            var pending = channel.sendData(ByteBuf.wrap(new byte[2 * 1024 * 1024]));
            var close = channel.close();
            assertThrows(TimeoutException.class, () -> close.get(200, TimeUnit.MILLISECONDS));
            assertFalse(pending.isDone());
            assertTrue(channel.signal(ProcessSignal.CHECK));
            channel.closeNow();
            close.get(3, TimeUnit.SECONDS);
            assertThrows(ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS));
            this.awaitReaped(channel);
        }
    }

    private void awaitReaped(StdioChannel channel) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (ProcessHandle.of(channel.getPid()).isPresent() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(ProcessHandle.of(channel.getPid()).isEmpty());
    }

    @Test
    void failedLaunchHasNoUsableChannel() throws Exception {
        try (NetManager manager = new NetManager()) {
            var address = new StdioSocketAddress("/missing/neta-child");
            assertThrows(IOException.class, () -> manager.connectSync(address, ctx -> {
            }, this.config));
        }
    }

    public static class Child {
        public static void main(String[] args) throws Exception {
            switch (args[0]) {
                case "args":
                    for (int i = 1; i < args.length; i++) {
                        System.out.print("[" + args[i] + "]");
                    }
                    break;
                case "env":
                    System.out.print(args[1] + ":" + System.getenv("NETA_CHILD_VAR") + ":" + Path.of(".").toRealPath());
                    System.err.print("err");
                    System.exit(7);
                    break;
                case "discard":
                    System.in.read();
                    System.err.write(new byte[2 * 1024 * 1024]);
                    System.err.flush();
                    System.out.print("ok");
                    break;
                case "echo":
                    System.in.transferTo(System.out);
                    System.err.print("end");
                    break;
                case "closedPipes":
                    System.err.close();
                    System.out.print("ready");
                    System.out.close();
                    System.exit(System.in.read());
                    break;
                case "refuseInput":
                    System.in.close();
                    System.out.print("response");
                    System.err.print("diagnostic");
                    break;
                case "tree":
                    Process nested = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", System.getProperty("java.class.path"), Child.class.getName(), "wait").start();
                    if (nested.waitFor(10, TimeUnit.SECONDS)) {
                        System.out.print("child exited");
                    } else {
                        nested.destroyForcibly();
                    }
                    break;
                case "wait":
                    Thread.sleep(30000);
                    break;
            }
        }
    }
}
