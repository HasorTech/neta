/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.unix.NativeUnix;

/** Unix-domain socket semantics. Probe the actual OS before using optional packet modes. */
public enum UnixSocketType {
    STREAM(NativeUnix.STREAM),
    DATAGRAM(NativeUnix.DATAGRAM),
    SEQPACKET(NativeUnix.SEQPACKET);

    final int code;

    UnixSocketType(int code) {
        this.code = code;
    }

    public boolean isSupported() {
        try {
            return NativeLibraryResources.unix().isSupported(this.code);
        } catch (LinkageError unsupported) {
            return false;
        }
    }
}
