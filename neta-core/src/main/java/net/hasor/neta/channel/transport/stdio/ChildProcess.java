/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.stdio.NativeStdio;

/** Owns the native process identity independently of the three pipes. */
final class ChildProcess implements Closeable {
    private final NativeStdio.Child     child;
    private final boolean               tree;
    private final ProcessSignalSelector selector;
    private final long                  started = System.nanoTime();
    final         long                  pid;
    final         StdioPipe             input;
    final         StdioPipe             output;
    final         StdioPipe             error;
    private final StdioPipe             watcher;
    private       StdioExitEvent        exit;
    private       boolean               released;
    private       boolean               forced;

    ChildProcess(SoContextService context, StdioSocketAddress address, StdioSoConfig config) throws IOException {
        this.tree = config.isProcessTree();
        this.selector = config.getProcessTreeSelector();
        this.child = NativeLibraryResources.stdio().launch(address.getCommand(), config.getWorkingDirectory(), //
                config.getEnvironment(), config.isRedirectErrorStream());
        this.pid = this.child.pid();
        StdioPipe stdin = null;
        StdioPipe stdout = null;
        StdioPipe stderr = null;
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

    private StdioPipe adopt(SoContextService context, NativeStdio.Pipe pipe) throws IOException {
        return pipe == null ? null : new StdioPipe(context, pipe);
    }

    boolean hasWatcher() {
        return this.watcher != null;
    }

    void watch(Runnable callback) throws IOException {
        if (this.watcher != null) {
            this.watcher.watchExit(callback);
        }
    }

    synchronized StdioExitEvent poll() throws IOException {
        if (!this.released && this.exit == null) {
            NativeStdio.Exit status = this.child.poll();
            if (status != null) {
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - this.started);
                this.exit = new StdioExitEvent(this.pid, status, elapsed);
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
