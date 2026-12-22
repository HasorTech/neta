/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** Point-in-time information about one member of a launched process group. Unsupported counters are null. */
public final class ProcessInfo {
    private final long         pid;
    private final boolean      root;
    private final Long         parentPid;
    private final String       command;
    private final List<String> arguments;
    private final Instant      startTime;
    private final Duration     cpuTime;
    private final boolean      alive;
    private       Long         residentBytes;
    private       Long         peakResidentBytes;
    private       Integer      threads;
    private       Integer      openDescriptors;

    ProcessInfo(long pid, boolean root, ProcessHandle handle) {
        this.pid = pid;
        this.root = root;
        this.alive = handle != null && handle.isAlive();
        ProcessHandle.Info info = this.alive ? handle.info() : null;
        this.parentPid = this.alive ? handle.parent().map(ProcessHandle::pid).orElse(null) : null;
        this.command = info == null ? null : info.command().orElse(null);
        this.arguments = info == null ? List.of() : info.arguments().map(List::of).orElse(List.of());
        this.startTime = info == null ? null : info.startInstant().orElse(null);
        this.cpuTime = info == null ? null : info.totalCpuDuration().orElse(null);
        if (this.alive && Files.isDirectory(Path.of("/proc/self"))) {
            this.readCounters(Path.of("/proc", Long.toString(pid)));
        }
    }

    private void readCounters(Path base) {
        try {
            for (String line : Files.readAllLines(base.resolve("status"))) {
                if (line.startsWith("VmRSS:")) {
                    this.residentBytes = this.value(line) * 1024;
                } else if (line.startsWith("VmHWM:")) {
                    this.peakResidentBytes = this.value(line) * 1024;
                } else if (line.startsWith("Threads:")) {
                    this.threads = (int) this.value(line);
                }
            }
            try (var descriptors = Files.list(base.resolve("fd"))) {
                this.openDescriptors = (int) descriptors.count();
            }
        } catch (IOException | NumberFormatException ignored) {
            // A member can exit between enumeration and sampling.
        }
    }

    private long value(String line) {
        String value = line.substring(line.indexOf(':') + 1).trim();
        int space = value.indexOf(' ');
        return Long.parseLong(space < 0 ? value : value.substring(0, space));
    }

    public long getPid() {
        return this.pid;
    }

    public boolean isRoot() {
        return this.root;
    }

    public boolean isAlive() {
        return this.alive;
    }

    public Long getParentPid() {
        return this.parentPid;
    }

    public String getCommand() {
        return this.command;
    }

    public List<String> getArguments() {
        return this.arguments;
    }

    public Instant getStartTime() {
        return this.startTime;
    }

    public Duration getCpuTime() {
        return this.cpuTime;
    }

    public Long getResidentBytes() {
        return this.residentBytes;
    }

    public Long getPeakResidentBytes() {
        return this.peakResidentBytes;
    }

    public Integer getThreads() {
        return this.threads;
    }

    public Integer getOpenDescriptors() {
        return this.openDescriptors;
    }
}
