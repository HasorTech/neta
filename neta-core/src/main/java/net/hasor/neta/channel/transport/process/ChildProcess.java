/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.SelectionKey;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.NativeDescriptor;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.process.NativeProcess;

/** Owns the native process identity independently of the three pipes. */
final class ChildProcess implements Closeable {
    private final NativeProcess.Child   child;
    private final boolean               tree;
    private final ProcessSignalSelector selector;
    private final long                  started = System.nanoTime();
    final         long                  pid;
    final         NativeDescriptor<?>   input;
    final         NativeDescriptor<?>   output;
    final         NativeDescriptor<?>   error;
    private final NativeDescriptor<?>   watcher;
    private       ProcessExitMessage    exit;
    private       boolean               released;
    private       boolean               forced;

    ChildProcess(SoContextService context, ProcessSocketAddress address, ProcessSoConfig config) throws IOException {
        this.tree = config.isProcessTree();
        this.selector = config.getProcessTreeSelector();
        this.child = NativeLibraryResources.process().launch(address.getCommand(), config.getWorkingDirectory(), //
                config.getEnvironment(), config.isRedirectErrorStream());
        this.pid = this.child.pid();
        NativeDescriptor<?> stdin = null;
        NativeDescriptor<?> stdout = null;
        NativeDescriptor<?> stderr = null;
        try {
            stdin = this.adopt(context, this.child.takeStdin());
            stdout = this.adopt(context, this.child.takeStdout());
            stderr = this.adopt(context, this.child.takeStderr());
            this.watcher = this.adopt(context, this.child.takeWatcher());
        } catch (Throwable failure) {
            IOUtils.closeQuietly(stdin);
            IOUtils.closeQuietly(stdout);
            IOUtils.closeQuietly(stderr);
            this.terminate();
            throw failure;
        }
        this.input = stdin;
        this.output = stdout;
        this.error = stderr;
    }

    private NativeDescriptor<?> adopt(SoContextService context, NativeProcess.Pipe pipe) throws IOException {
        if (pipe == null) {
            return null;
        }
        try {
            return new NativeDescriptor<>(context, pipe, pipe.descriptor(), //
                    (data, limit, peer) -> pipe.read(data, limit), //
                    (data, offset, length, peer) -> pipe.write(data, offset, length));
        } catch (Throwable failure) {
            pipe.close();
            throw failure;
        }
    }

    boolean hasWatcher() {
        return this.watcher != null;
    }

    void watch(Runnable callback) throws IOException {
        if (this.watcher != null) {
            this.watcher.watch(SelectionKey.OP_READ, callback);
        }
    }

    synchronized ProcessExitMessage poll() throws IOException {
        if (!this.released && this.exit == null) {
            NativeProcess.Exit status = this.child.poll();
            if (status != null) {
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - this.started);
                this.exit = new ProcessExitMessage(this.pid, status, elapsed);
                IOUtils.closeQuietly(this.watcher);
            }
        }
        return this.exit;
    }

    synchronized ProcessInfo info() {
        ProcessHandle root = this.released || this.exit != null ? null : ProcessHandle.of(this.pid).orElse(null);
        return new ProcessInfo(this.pid, true, root);
    }

    synchronized List<ProcessInfo> members() {
        if (this.released) {
            return List.of();
        }
        List<ProcessInfo> result = new ArrayList<>();
        if (this.exit == null) {
            result.add(this.info());
        }
        if (this.tree) {
            // The group also includes descendants reparented after the root exits.
            ProcessHandle root = this.exit == null ? ProcessHandle.of(this.pid).orElse(null) : null;
            try (var processes = root == null ? ProcessHandle.allProcesses() : root.descendants()) {
                processes.filter(p -> p.pid() != this.pid && this.child.isMember(p.pid())).forEach(p -> result.add(new ProcessInfo(p.pid(), false, p)));
            }
        }
        return List.copyOf(result);
    }

    boolean signal(ProcessSignal signal) throws IOException {
        if (this.selector == null) {
            return this.send(this.tree ? 0 : this.pid, signal);
        }
        if (!signal.isSupported()) {
            return false;
        }
        boolean delivered = false;
        for (ProcessInfo member : this.members()) {
            if (this.selector.select(signal, member)) {
                delivered |= this.send(member.getPid(), signal);
            }
        }
        return delivered;
    }

    private synchronized boolean send(long target, ProcessSignal signal) throws IOException {
        return !this.released && this.child.signal(target, signal.name());
    }

    boolean force() throws IOException {
        synchronized (this) {
            if (this.forced || this.released) {
                return true;
            }
            this.forced = true;
        }
        if (this.selector == null) {
            this.signal(ProcessSignal.KILL);
            return true;
        }
        boolean rootSelected = true;
        for (ProcessInfo member : this.members()) {
            if (this.selector.select(ProcessSignal.KILL, member)) {
                this.send(member.getPid(), ProcessSignal.KILL);
            } else if (member.isRoot()) {
                rootSelected = false;
            }
        }
        return rootSelected;
    }

    private void terminate() throws IOException {
        try {
            if (this.poll() == null || this.tree && this.send(0, ProcessSignal.CHECK)) {
                this.force();
            }
        } finally {
            synchronized (this) {
                this.released = true;
                this.child.close();
            }
        }
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeQuietly(this.input);
        IOUtils.closeQuietly(this.output);
        IOUtils.closeQuietly(this.error);
        IOUtils.closeQuietly(this.watcher);
        this.terminate();
    }
}
