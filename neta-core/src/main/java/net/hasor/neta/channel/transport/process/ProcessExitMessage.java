/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import net.hasor.neta.internal.natives.process.NativeProcess;

/** Terminal process status. A signal, core dump or exit code can be unavailable on a platform. */
public final class ProcessExitMessage implements ProcessMessage {
    private final long    pid;
    private final Integer exitCode;
    private final Integer signal;
    private final Boolean coreDumped;
    private final long    elapsedMillis;

    ProcessExitMessage(long pid, NativeProcess.Exit status, long elapsedMillis) {
        this.pid = pid;
        this.exitCode = status.getExitCode();
        this.signal = status.getSignal();
        this.coreDumped = status.isCoreDumped();
        this.elapsedMillis = elapsedMillis;
    }

    @Override
    public ProcessMessageType getType() {
        return ProcessMessageType.EXIT;
    }

    public long getPid() {
        return this.pid;
    }

    public boolean isNormalExit() {
        return this.exitCode != null;
    }

    public Integer getExitCode() {
        return this.exitCode;
    }

    public Integer getSignal() {
        return this.signal;
    }

    public Boolean isCoreDumped() {
        return this.coreDumped;
    }

    public long getElapsedMillis() {
        return this.elapsedMillis;
    }
}
