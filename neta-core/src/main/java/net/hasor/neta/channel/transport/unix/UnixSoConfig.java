/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.net.UnixDomainSocketAddress;
import java.util.Objects;
import net.hasor.neta.channel.SoConfig;

/** Configuration for a filesystem Unix-domain socket. */
public final class UnixSoConfig extends SoConfig {
    private UnixSocketType          type           = UnixSocketType.STREAM;
    private UnixDomainSocketAddress localAddress;
    private int                     maxPacketBytes = 65536;
    private int                     backlog        = 128;

    public UnixSoConfig() {
        super(UnixProvider.NAME);
    }

    public UnixSocketType getType() {
        return this.type;
    }

    public void setType(UnixSocketType type) {
        this.type = Objects.requireNonNull(type, "type");
    }

    public UnixDomainSocketAddress getLocalAddress() {
        return this.localAddress;
    }

    /** Optional client-side path. Datagram clients get a temporary reply path by default. */
    public void setLocalAddress(UnixDomainSocketAddress address) {
        this.localAddress = address;
    }

    public int getMaxPacketBytes() {
        return this.maxPacketBytes;
    }

    public void setMaxPacketBytes(int maxPacketBytes) {
        if (maxPacketBytes <= 0 || maxPacketBytes == Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid maximum packet length");
        }
        this.maxPacketBytes = maxPacketBytes;
    }

    public int getBacklog() {
        return this.backlog;
    }

    public void setBacklog(int backlog) {
        if (backlog < 1) {
            throw new IllegalArgumentException("backlog must be positive");
        }
        this.backlog = backlog;
    }
}
