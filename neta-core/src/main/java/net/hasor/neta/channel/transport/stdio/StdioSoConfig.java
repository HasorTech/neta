/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.File;
import java.util.Map;
import java.util.Objects;
import net.hasor.neta.bytebuf.SwapFileByteBuf;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoConfig;

/**
 * Child environment, output buffering and termination policy.
 * {@link #setConnectTimeoutMs(int)} limits launch queueing and process creation, including pipe
 * acquisition. Defaults to 10 seconds. Non-positive values disable the startup deadline.
 */
public final class StdioSoConfig extends SoConfig {
    private File                  workingDirectory;
    private Map<String, String>   environment          = Map.of();
    private boolean               redirectErrorStream;
    private ProtoInitializer      stderrInitializer    = ctx -> {
    };
    private boolean               processTree          = true;
    private ProcessSignalSelector selector;
    private int                   processExitTimeoutMs = 3000;
    private boolean               swapEnabled;
    private int                   swapMemoryThreshold  = SwapFileByteBuf.DEFAULT_MEM_THRESHOLD;
    private int                   swapMaxBytes         = 1024 * 1024 * 1024;

    public StdioSoConfig() {
        super(StdioProvider.NAME);
        this.setSoBufSize(16384, 16384);
    }

    public File getWorkingDirectory() {
        return this.workingDirectory;
    }

    public void setWorkingDirectory(File directory) {
        this.workingDirectory = directory;
    }

    public Map<String, String> getEnvironment() {
        return this.environment;
    }

    /** Override selected entries in the inherited environment. */
    public void setEnvironment(Map<String, String> environment) {
        environment.forEach((key, value) -> {
            if (key.isEmpty() || key.indexOf('=') != -1 || key.indexOf(0) != -1 || value.indexOf(0) != -1) {
                throw new IllegalArgumentException("Invalid environment entry");
            }
        });
        this.environment = Map.copyOf(environment);
    }

    public boolean isRedirectErrorStream() {
        return this.redirectErrorStream;
    }

    public void setRedirectErrorStream(boolean redirectErrorStream) {
        this.redirectErrorStream = redirectErrorStream;
    }

    public ProtoInitializer getStderrInitializer() {
        return this.stderrInitializer;
    }

    /** Configure the read-only child before its first read. Ignored when stderr is redirected. */
    public void setStderrInitializer(ProtoInitializer initializer) {
        this.stderrInitializer = Objects.requireNonNull(initializer);
    }

    public boolean isProcessTree() {
        return this.processTree;
    }

    /** True selects the process group, false only its root. Replaces any previous selector. */
    public void setProcessTree(boolean processTree) {
        this.processTree = processTree;
        this.selector = null;
    }

    /** Filter individual members for every signal, including forced shutdown. */
    public void setProcessTree(ProcessSignalSelector selector) {
        this.selector = Objects.requireNonNull(selector, "selector");
        this.processTree = true;
    }

    public ProcessSignalSelector getProcessTreeSelector() {
        return this.selector;
    }

    public int getProcessExitTimeoutMs() {
        return this.processExitTimeoutMs;
    }

    /** Grace period after stdin drains. Zero forces termination immediately after EOF. */
    public void setProcessExitTimeoutMs(int timeoutMs) {
        if (timeoutMs < 0) {
            throw new IllegalArgumentException("Negative process exit timeout");
        }
        this.processExitTimeoutMs = timeoutMs;
    }

    public boolean isSwapEnabled() {
        return this.swapEnabled;
    }

    public void setSwapEnabled(boolean swapEnabled) {
        this.swapEnabled = swapEnabled;
    }

    public int getSwapMemoryThreshold() {
        return this.swapMemoryThreshold;
    }

    /** In-memory threshold per output stream before SwapFileByteBuf spills to disk. */
    public void setSwapMemoryThreshold(int bytes) {
        if (bytes < 1) {
            throw new IllegalArgumentException("Invalid swap threshold");
        }
        this.swapMemoryThreshold = bytes;
    }

    public int getSwapMaxBytes() {
        return this.swapMaxBytes;
    }

    /** Maximum unread bytes per output stream. A full spool stops reading its pipe. */
    public void setSwapMaxBytes(int bytes) {
        if (bytes < 1) {
            throw new IllegalArgumentException("Invalid swap limit");
        }
        this.swapMaxBytes = bytes;
    }
}
