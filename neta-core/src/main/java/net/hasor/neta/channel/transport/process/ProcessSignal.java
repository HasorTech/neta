/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import net.hasor.neta.internal.natives.NativeLibraryResources;

/** Names are mapped by the native platform. CHECK probes existence without signalling. */
public enum ProcessSignal {
    CHECK,
    HUP,
    INT,
    TERM,
    KILL,
    PIPE,
    STOP,
    CONT;

    public boolean isSupported() {
        try {
            return NativeLibraryResources.process().isSupported(this.name());
        } catch (LinkageError unavailable) {
            return false;
        }
    }
}
