/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;

/**
 * Per-channel socket option configuration, including protocol type, buffer sizes, slot counts,
 * suspend flag, and timeout settings.
 * Built-in transport providers expose factories for their protocol-specific configuration.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class SoConfig {
    // Listener settings.
    private final String  protocol;
    // Queue slot settings.
    private       int     rcvSlotSize      = -1;
    private       int     sndSlotSize      = -1;
    private       boolean suspend          = false;
    // Socket settings.
    private       Integer soRcvBuf         = null; // SO_RCVBUF in bytes.
    private       Integer soSndBuf         = null; // SO_SNDBUF in bytes.
    private       Integer soReadTimeoutMs  = -1;   // Read-idle timeout in milliseconds.
    private       Integer soWriteTimeoutMs = -1;   // Write-idle timeout in milliseconds.
    private       int     connectTimeoutMs = 10 * 1000; // Connect timeout in milliseconds.

    /**
     * Create the base socket configuration for the specified protocol.
     * @param protocol protocol name
     */
    protected SoConfig(String protocol) {
        this.protocol = protocol;
    }

    /** Return the inbound message limit per queue. The default {@code -1} is unbounded. */
    public int getRcvSlotSize() {
        return this.rcvSlotSize;
    }

    /**
     * Set the receive limit in messages for the root receive queue and each main pipeline
     * node's {@code rcvUp} unless overridden by {@link ProtoConfig}. Use {@code -1} for no limit.
     */
    public void setRcvSlotSize(int rcvSlotSize) {
        this.rcvSlotSize = rcvSlotSize;
    }

    /** Return the outbound message limit per queue. The default {@code -1} is unbounded. */
    public int getSndSlotSize() {
        return this.sndSlotSize;
    }

    /**
     * Set the send limit in messages for the root send queue and each main pipeline
     * node's {@code sndUp} unless overridden by {@link ProtoConfig}. Use {@code -1} for no limit.
     */
    public void setSndSlotSize(int sndSlotSize) {
        this.sndSlotSize = sndSlotSize;
    }

    /** Return the transport protocol name, for example TCP, UDP, or QUIC. */
    public String getProtocol() {
        return this.protocol;
    }

    /** Return {@code true} if new accept operations are currently suspended. */
    public boolean isSuspend() {
        return this.suspend;
    }

    /** Suspend or resume the listener from accepting new connections. */
    public void setSuspend(boolean suspend) {
        this.suspend = suspend;
    }

    /** Convenience method that sets both SO_RCVBUF and SO_SNDBUF. */
    public void setSoBufSize(int soRcvBuf, int soSndBuf) {
        this.soRcvBuf = soRcvBuf;
        this.soSndBuf = soSndBuf;
    }

    /** Return the SO_RCVBUF hint, or {@code null} to use the operating system default. */
    public Integer getSoRcvBuf() {
        return this.soRcvBuf;
    }

    /** Set the SO_RCVBUF socket option in bytes. */
    public void setSoRcvBuf(Integer soRcvBuf) {
        this.soRcvBuf = soRcvBuf;
    }

    /** Return the SO_SNDBUF hint, or {@code null} to use the operating system default. */
    public Integer getSoSndBuf() {
        return this.soSndBuf;
    }

    /** Set the SO_SNDBUF socket option in bytes. */
    public void setSoSndBuf(Integer soSndBuf) {
        this.soSndBuf = soSndBuf;
    }

    /** Return the read-idle timeout in milliseconds; null and nonpositive values disable it. */
    public Integer getSoReadTimeoutMs() {
        return this.soReadTimeoutMs;
    }

    /**
     * Set the TCP read-idle notification interval; null and nonpositive values disable it.
     * Notifications do not cancel the pending socket read. The application decides whether to
     * close the channel or keep receiving; further idle intervals produce further notifications.
     */
    public void setSoReadTimeoutMs(Integer soReadTimeoutMs) {
        this.soReadTimeoutMs = soReadTimeoutMs;
    }

    /** Return the socket write timeout in milliseconds; null and nonpositive values disable it. */
    public Integer getSoWriteTimeoutMs() {
        return this.soWriteTimeoutMs;
    }

    /**
     * Set the socket write timeout; null and nonpositive values disable it.
     * A TCP native write timeout is fatal: the channel closes and pending sends fail because
     * the JDK does not guarantee the buffer state or permit another write after a timeout.
     */
    public void setSoWriteTimeoutMs(Integer soWriteTimeoutMs) {
        this.soWriteTimeoutMs = soWriteTimeoutMs;
    }

    /** Return the connection establishment timeout in milliseconds. */
    public int getConnectTimeoutMs() {
        return this.connectTimeoutMs;
    }

    /** Set the maximum time to wait for a connection to be established. */
    public void setConnectTimeoutMs(int connectTimeoutMs) {
        this.connectTimeoutMs = connectTimeoutMs;
    }
}
