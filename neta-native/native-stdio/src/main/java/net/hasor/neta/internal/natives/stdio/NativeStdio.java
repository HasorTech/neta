/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.internal.natives.stdio;
import java.io.*;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonReadableChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SelectableChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import jdk.nio.Channels;

/** Starts a child with nonblocking pipes. No shell parsing or attachment to existing processes. */
public final class NativeStdio {
    public static final int AGAIN = -2;

    // Order of the values returned by the POSIX and Windows launchers.
    private static final int PID     = 0;
    private static final int STDIN   = 1;
    private static final int STDOUT  = 2;
    private static final int STDERR  = 3;
    private static final int WATCHER = 4;
    private static final int PROCESS = 5;

    static {
        new NativeLibraryResolver().load();
    }

    private final boolean windows = System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows");
    private final long    maxPid  = this.windows ? 0xffffffffL : Integer.MAX_VALUE;

    public boolean isSupported(String signal) {
        return this.number(Objects.requireNonNull(signal)) >= 0;
    }

    /** Environment entries override inherited variables. A null directory inherits the current directory. */
    public Child launch(List<String> command, File directory, Map<String, String> overrides, boolean mergeError) throws IOException {
        command = List.copyOf(command);
        if (command.isEmpty() || command.get(0).isEmpty() || command.stream().anyMatch(s -> s.indexOf(0) >= 0)) {
            throw new IllegalArgumentException("Missing executable or invalid process argument");
        }
        String cwd = directory == null ? "" : directory.getAbsolutePath();
        if (cwd.indexOf(0) >= 0) {
            throw new IOException("Invalid working directory");
        }
        Map<String, String> environment = this.windows ? new TreeMap<>(String.CASE_INSENSITIVE_ORDER) : new LinkedHashMap<>();
        environment.putAll(System.getenv());
        overrides.forEach((key, value) -> {
            if (key.isEmpty() || key.indexOf('=') >= 0 || key.indexOf(0) >= 0 || value.indexOf(0) >= 0) {
                throw new IllegalArgumentException("Invalid environment entry");
            }
            environment.put(key, value);
        });
        List<String> vars = new ArrayList<>();
        environment.forEach((key, value) -> vars.add(key + "=" + value));
        long[] handles = new long[PROCESS + 1];
        if (this.windows) {
            StringJoiner line = new StringJoiner(" ");
            command.forEach(argument -> line.add(this.quote(argument)));
            byte[][] wide = { cwd.getBytes(StandardCharsets.UTF_16LE), line.toString().getBytes(StandardCharsets.UTF_16LE), //
                    String.join("\0", vars).getBytes(StandardCharsets.UTF_16LE) };
            this.start(wide, null, null, mergeError, handles);
        } else {
            String executable = command.get(0);
            if (!executable.contains("/")) {
                for (String entry : environment.getOrDefault("PATH", "/bin:/usr/bin").split(":", -1)) {
                    Path path = Path.of(cwd).resolve(entry).resolve(executable);
                    if (Files.isExecutable(path) && !Files.isDirectory(path)) {
                        executable = path.toAbsolutePath().toString();
                        break;
                    }
                }
                if (!executable.contains("/")) {
                    throw new IOException("Command not found: " + executable);
                }
            }
            this.start(this.bytes(List.of(cwd, executable)), this.bytes(command), this.bytes(vars), mergeError, handles);
        }
        return new Child(handles);
    }

    private byte[][] bytes(List<String> strings) {
        return strings.stream().map(s -> s.getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
    }

    private String quote(String argument) {
        StringBuilder quoted = new StringBuilder("\"");
        int slashes = 0;
        for (int i = 0; i < argument.length(); ++i) {
            char c = argument.charAt(i);
            if (c == '\\') {
                slashes++;
            } else {
                quoted.append("\\".repeat(c == '"' ? slashes * 2 + 1 : slashes)).append(c);
                slashes = 0;
            }
        }
        return quoted.append("\\".repeat(slashes * 2)).append('"').toString();
    }

    /** The child owns each pipe until it is taken. A taken pipe has its own lifetime, even after exit. */
    public final class Child implements Closeable {
        private final long[] handles;
        private final int[]  status = new int[3];
        private       Exit   exit;

        private Child(long[] handles) {
            this.handles = handles;
        }

        public long pid() {
            return this.handles[PID];
        }

        public Pipe takeStdin() {
            return this.take(STDIN);
        }

        public Pipe takeStdout() {
            return this.take(STDOUT);
        }

        /** Null when stderr was redirected to stdout. */
        public Pipe takeStderr() {
            return this.take(STDERR);
        }

        /** Optional exit descriptor for a selector. Only poll() can consume the exit status. */
        public Pipe takeWatcher() {
            return this.take(WATCHER);
        }

        private synchronized Pipe take(int index) {
            long fd = this.handles[index];
            if (fd == -1) {
                return null;
            }
            this.handles[index] = -1;
            return new Pipe(fd, index);
        }

        public synchronized boolean isMember(long pid) {
            return this.handles[PROCESS] != -1 && pid > 0 && pid <= maxPid && NativeStdio.this.member(this.handles[PROCESS], pid);
        }

        /** Target zero addresses the group. Unsupported signals and unrelated processes return false. */
        public synchronized boolean signal(long target, String signal) throws IOException {
            if (this.handles[PROCESS] == -1 || target < 0 || target > maxPid || target == this.pid() && this.exit != null) {
                return false;
            }
            int number = NativeStdio.this.number(Objects.requireNonNull(signal));
            return number >= 0 && NativeStdio.this.signal(this.handles[PROCESS], target, number);
        }

        /** Returns null while running, otherwise the same exit status on each call. */
        public synchronized Exit poll() throws IOException {
            if (this.exit == null) {
                if (this.handles[PROCESS] == -1) {
                    throw new ClosedChannelException();
                }
                if (waitExit(this.handles[PROCESS], this.status, false)) {
                    this.exit = new Exit(this.status);
                }
            }
            return this.exit;
        }

        /** Release the process handle and unclaimed pipes. The caller decides whether to kill the process. */
        @Override
        public synchronized void close() throws IOException {
            long handle = this.handles[PROCESS];
            if (handle == -1) {
                return;
            }
            for (int i = STDIN; i <= WATCHER; i++) {
                if (this.handles[i] != -1) {
                    NativeStdio.this.close(this.handles[i]);
                    this.handles[i] = -1;
                }
            }
            try {
                if (!windows && this.poll() == null) {
                    // A retained POSIX child must still be reaped after its owner has closed.
                    ProcessHandle.of(this.pid()).ifPresent(child -> child.onExit().thenRun(() -> {
                        try {
                            waitExit(handle, new int[3], false);
                        } catch (IOException ignored) {
                            // The JVM or another waiter already reaped the child.
                        }
                    }));
                }
            } finally {
                this.handles[PROCESS] = -1;
                release(handle);
            }
        }
    }

    /** Unavailable status fields are null. */
    public static final class Exit {
        private final Integer code;
        private final Integer signal;
        private final Boolean coreDumped;

        private Exit(int[] status) {
            this.code = status[0] == -1 ? null : status[0];
            this.signal = status[1] == -1 ? null : status[1];
            this.coreDumped = status[2] == -1 ? null : status[2] != 0;
        }

        public Integer getExitCode() {
            return this.code;
        }

        public Integer getSignal() {
            return this.signal;
        }

        public Boolean isCoreDumped() {
            return this.coreDumped;
        }
    }

    /** Nonblocking pipe. Retry AGAIN after readiness, with the same range for pending Windows I/O. */
    public final class Pipe implements Closeable {
        private final int               index;
        private       long              fd;
        private       SelectableChannel channel;

        private Pipe(long fd, int index) {
            this.fd = fd;
            this.index = index;
        }

        private long handle() throws ClosedChannelException {
            if (this.fd == -1 || this.channel != null && !this.channel.isOpen()) {
                throw new ClosedChannelException();
            }
            return this.fd;
        }

        /** Borrowed until close, null for Windows overlapped pipes. */
        public synchronized FileDescriptor descriptor() throws IOException {
            return NativeStdio.this.descriptor(this.handle());
        }

        /**
         * The pipe's non-blocking channel for readiness notifications, or null for Windows
         * overlapped pipes. Closing either view releases the pipe after its last key is removed.
         */
        public synchronized SelectableChannel selectableChannel() throws IOException {
            long handle = this.handle();
            if (this.channel == null) {
                FileDescriptor descriptor = NativeStdio.this.descriptor(handle);
                if (descriptor == null) {
                    return null;
                }
                this.channel = Channels.readWriteSelectableChannel(descriptor, new Channels.SelectableChannelCloser() {
                    @Override
                    public void implCloseChannel(SelectableChannel channel) {
                        if (!channel.isRegistered()) {
                            release();
                        }
                    }

                    @Override
                    public void implReleaseChannel(SelectableChannel channel) {
                        release();
                    }
                }).configureBlocking(false);
            }
            return this.channel;
        }

        public synchronized int read(byte[] data, int limit) throws IOException {
            if (this.index != STDOUT && this.index != STDERR) {
                throw new NonReadableChannelException();
            }
            Objects.checkFromIndexSize(0, limit, data.length);
            long handle = this.handle();
            return limit == 0 ? 0 : NativeStdio.this.read(handle, data, limit);
        }

        public synchronized int write(byte[] data, int offset, int length) throws IOException {
            if (this.index != STDIN) {
                throw new NonWritableChannelException();
            }
            Objects.checkFromIndexSize(offset, length, data.length);
            return NativeStdio.this.write(this.handle(), data, offset, length);
        }

        @Override
        public void close() {
            SelectableChannel current;
            synchronized (this) {
                current = this.channel;
                if (current == null) {
                    this.release();
                    return;
                }
            }
            // The channel's close callback can acquire the pipe lock from another thread.
            try {
                current.close();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        private synchronized void release() {
            if (this.fd != -1) {
                NativeStdio.this.close(this.fd);
                this.fd = -1;
            }
        }
    }

    private native void start(byte[][] paths, byte[][] command, byte[][] environment, boolean merge, long[] handles) throws IOException;

    private native int number(String name);

    private native boolean member(long handle, long pid);

    private native boolean signal(long handle, long pid, int number) throws IOException;

    private native boolean waitExit(long handle, int[] status, boolean block) throws IOException;

    private native void release(long handle);

    private native FileDescriptor descriptor(long fd) throws IOException;

    private native int read(long fd, byte[] data, int limit) throws IOException;

    private native int write(long fd, byte[] data, int offset, int count) throws IOException;

    private native void close(long fd);
}
