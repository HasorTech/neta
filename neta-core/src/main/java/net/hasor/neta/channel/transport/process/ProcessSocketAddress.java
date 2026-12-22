/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.net.SocketAddress;
import java.util.List;
import java.util.stream.Stream;

/** Executable and literal arguments for a new child process. No shell parsing or PID attachment. */
public final class ProcessSocketAddress extends SocketAddress {
    private final List<String> command;

    public ProcessSocketAddress(String executable, String... arguments) {
        this(Stream.concat(Stream.of(executable), Stream.of(arguments)).toList());
    }

    public ProcessSocketAddress(List<String> command) {
        this.command = List.copyOf(command);
        if (this.command.isEmpty() || this.command.get(0).isEmpty() || this.command.stream().anyMatch(s -> s.indexOf(0) != -1)) {
            throw new IllegalArgumentException("Missing executable or invalid process argument");
        }
    }

    public List<String> getCommand() {
        return this.command;
    }

    @Override
    public String toString() {
        return this.command.get(0);
    }
}
