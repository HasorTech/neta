/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.internal.natives.process;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonReadableChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class NativeProcessTest {
    private final NativeProcess processes = new NativeProcess();

    @Test
    void launchUsesLiteralArgumentsWorkingDirectoryAndEnvironment(@TempDir Path directory) throws Exception {
        var command = this.command("args", "a b \"quoted\" \\");
        var overrides = Map.of("NETA_TEST", "child");
        try (var child = this.processes.launch(command, directory.toFile(), overrides, false); var out = child.takeStdout(); var err = child.takeStderr()) {
            assertEquals(directory.toRealPath() + ":child:" + command.get(command.size() - 1), this.drain(out));
            assertEquals("stderr", this.drain(err));
            var exit = this.awaitExit(child);
            assertEquals(7, exit.getExitCode());
            assertNull(exit.getSignal());
            assertNull(exit.isCoreDumped());
            assertSame(exit, child.poll());
        }
    }

    @Test
    void stdinEofAllowsMergedOutputToDrainAfterExit() throws Exception {
        try (var child = this.processes.launch(this.command("echo", ""), null, Map.of(), true); var out = child.takeStdout()) {
            assertNull(child.takeStderr());
            assertNull(child.poll());
            assertEquals(NativeProcess.AGAIN, out.read(new byte[32], 32));
            try (var in = child.takeStdin()) {
                assertEquals(3, this.write(in, "abcde".getBytes(StandardCharsets.UTF_8), 1, 3));
            }
            assertEquals(0, this.awaitExit(child).getExitCode());
            assertEquals("bcdstderr", this.drain(out));
        }
    }

    @Test
    void takenPipeOutlivesReleasedProcessHandle() throws Exception {
        try (var child = this.processes.launch(this.command("echo", ""), null, Map.of(), false); var err = child.takeStderr()) {
            assertNull(child.takeStderr());
            child.takeStdin().close();
            assertEquals(0, this.awaitExit(child).getExitCode());
            child.close();
            assertNull(child.takeStdout());
            assertFalse(child.signal(0, "CHECK"));
            assertEquals("stderr", this.drain(err));
        }
    }

    @Test
    void closingTheProcessHandleKeepsTransferredPipesUsableUntilEof() throws Exception {
        try (var child = this.processes.launch(this.command("echo", ""), null, Map.of(), true); var in = child.takeStdin(); var out = child.takeStdout()) {
            var peer = ProcessHandle.of(child.pid()).orElseThrow();
            child.close();
            assertTrue(peer.isAlive());
            assertThrows(ClosedChannelException.class, child::poll);
            assertEquals(1, this.write(in, new byte[] { 'a' }, 0, 1));
            in.close();
            assertEquals("astderr", this.drain(out));
            while (peer.isAlive()) {
                Thread.sleep(1);
            }
        }
    }

    @Test
    void pipeDescriptorsAndOptionalExitWatcherHaveIndependentLifetimes() throws Exception {
        try (var child = this.processes.launch(this.command("echo", ""), null, Map.of(), true); var in = child.takeStdin(); var watcher = child.takeWatcher()) {
            assertNull(child.takeWatcher());
            if (System.getProperty("os.name").startsWith("Windows")) {
                assertNull(in.descriptor());
            } else {
                assertTrue(in.descriptor().valid());
            }
            if (watcher != null) {
                assertTrue(watcher.descriptor().valid());
                assertThrows(NonReadableChannelException.class, () -> watcher.read(new byte[1], 1));
            }
            in.close();
            assertThrows(ClosedChannelException.class, in::descriptor);
            assertEquals(0, this.awaitExit(child).getExitCode());
        }
    }

    @Test
    void reportsSupportedSignalNames() {
        assertTrue(this.processes.isSupported("KILL"));
        assertTrue(this.processes.isSupported("CHECK"));
        assertFalse(this.processes.isSupported("UNKNOWN"));
    }

    @Test
    void signalTargetsOnlyTheChildGroup() throws Exception {
        try (var child = this.processes.launch(this.command("echo", ""), null, Map.of(), false)) {
            assertTrue(child.isMember(child.pid()));
            assertTrue(child.signal(child.pid(), "CHECK"));
            assertTrue(child.signal(0, "CHECK"));
            assertFalse(child.signal(ProcessHandle.current().pid(), "CHECK"));
            assertFalse(child.signal((1L << 32) + child.pid(), "CHECK"));
            assertFalse(child.signal(child.pid(), "UNKNOWN"));
            assertTrue(child.signal(0, "KILL"));
            var exit = this.awaitExit(child);
            if (System.getProperty("os.name").startsWith("Windows")) {
                assertEquals(1, exit.getExitCode());
            } else {
                assertNull(exit.getExitCode());
                assertNotNull(exit.getSignal());
            }
            assertFalse(child.signal(child.pid(), "CHECK"));
        }
    }

    @Test
    void invalidRangesAndPipeDirectionsAreRejectedBeforeNativeIo() throws Exception {
        try (var child = this.processes.launch(this.command("echo", ""), null, Map.of(), false); var in = child.takeStdin(); var out = child.takeStdout()) {
            byte[] bytes = new byte[2];
            assertThrows(NonReadableChannelException.class, () -> in.read(bytes, 1));
            assertThrows(NonWritableChannelException.class, () -> out.write(bytes, 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> in.write(bytes, 1, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> out.read(bytes, 3));
            in.close();
            assertThrows(ClosedChannelException.class, () -> in.write(bytes, 0, 1));
            assertEquals(0, this.awaitExit(child).getExitCode());
        }
    }

    @Test
    void failedExecReportsAnIoError(@TempDir Path directory) {
        var command = List.of(directory.resolve("missing-executable").toString());
        assertThrows(IOException.class, () -> this.processes.launch(command, null, Map.of(), false));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "bad=key", "bad\0key" })
    void invalidEnvironmentCannotReachTheChild(String key) {
        var environment = Map.of(key, "value");
        var command = List.of("java");
        assertThrows(IllegalArgumentException.class, () -> this.processes.launch(command, null, environment, false));
    }

    @Test
    void nulInArgumentIsNotSilentlyTruncated() {
        var command = List.of("java", "before\0after");
        assertThrows(IllegalArgumentException.class, () -> this.processes.launch(command, null, Map.of(), false));
    }

    private List<String> command(String mode, String value) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Path classes = Path.of(Peer.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        return List.of(java, "-cp", classes.toString(), Peer.class.getName(), mode, value);
    }

    private NativeProcess.Exit awaitExit(NativeProcess.Child child) throws Exception {
        NativeProcess.Exit exit;
        while ((exit = child.poll()) == null) {
            Thread.sleep(1);
        }
        return exit;
    }

    private int write(NativeProcess.Pipe pipe, byte[] data, int offset, int length) throws Exception {
        int count;
        while ((count = pipe.write(data, offset, length)) == NativeProcess.AGAIN) {
            Thread.sleep(1);
        }
        return count;
    }

    private String drain(NativeProcess.Pipe pipe) throws Exception {
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        byte[] buffer = new byte[32];
        int count;
        while ((count = pipe.read(buffer, buffer.length)) != -1) {
            if (count == NativeProcess.AGAIN) {
                Thread.sleep(1);
            } else {
                data.write(buffer, 0, count);
            }
        }
        return data.toString(StandardCharsets.UTF_8);
    }

    public static final class Peer {
        public static void main(String[] args) throws Exception {
            if (args[0].equals("args")) {
                String line = Path.of("").toRealPath() + ":" + System.getenv("NETA_TEST") + ":" + args[1];
                System.out.write(line.getBytes(StandardCharsets.UTF_8));
            } else {
                System.out.write(System.in.readAllBytes());
            }
            System.out.flush();
            System.err.print("stderr");
            System.exit(args[0].equals("args") ? 7 : 0);
        }
    }
}
