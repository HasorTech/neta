/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
/** Decide independently for each member, including the root process. */
@FunctionalInterface
public interface ProcessSignalSelector {
    boolean select(ProcessSignal signal, ProcessInfo process);
}
