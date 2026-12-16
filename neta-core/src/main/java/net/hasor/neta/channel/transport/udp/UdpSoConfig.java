/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.udp;
import net.hasor.neta.channel.SoConfig;

/**
 * Configuration object for UDP and UDP-based transports.
 * <p>In the current implementation, these settings control:
 * <ul>
 *   <li>local destination tracking for wildcard listeners via {@link #setPacketInfoEnabled(boolean)}</li>
 *   <li>the size of the receive packet buffer per transport instance via {@code rcvPacketSize}</li>
 *   <li>whether {@link UdpAsyncClientChannel} ignores datagrams that do not come from the
 *       configured remote peer via {@code rcvRemoteOnly}</li>
 *   <li>the retry policy used by {@link AbstractUdpWriteTask} when one datagram send cannot make
 *       progress immediately</li>
 * </ul>
 * <p>The buffer fields inherited from {@link SoConfig} are still mapped to operating-system socket
 * options through {@link UdpSoConfigUtils}. The logical receive-packet size resolved by
 * {@link UdpSoConfigUtils#getRcvPacketSize(UdpSoConfig)} determines the capacity of the shared
 * receive buffer used by {@link UdpTransport}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see UdpSoConfigUtils
 * @see net.hasor.neta.channel.SoConfig
 */
public class UdpSoConfig extends SoConfig {
    private long    idleTimeoutMs           = 60_000;
    private Integer rcvPacketSize;
    private boolean packetInfoEnabled;
    private boolean rcvRemoteOnly           = true;
    // Channel-level write-timeout retry configuration.
    private int     sndWriteRetryCount      = 0;   // 0 means disabled.
    private int     sndWriteRetryIntervalMs = 50;  // Delay between retries in milliseconds.

    /**
     * Create a configuration object with the UDP provider defaults.
     */
    public UdpSoConfig() {
        super(UdpProvider.NAME);
    }

    /**
     * Protected constructor for subclasses.
     * @param providerName the provider name
     */
    protected UdpSoConfig(String providerName) {
        super(providerName);
    }

    /** Idle timeout for plain UDP server peers, in milliseconds. Defaults to 60 seconds. */
    public long getIdleTimeoutMs() {
        return this.idleTimeoutMs;
    }

    /**
     * Set the idle timeout for each logical UDP server channel. Zero disables idle eviction.
     * UDP clients, QUIC and UDT retain their own lifecycles.
     * @param idleTimeoutMs non-negative timeout in milliseconds
     */
    public void setIdleTimeoutMs(long idleTimeoutMs) {
        if (idleTimeoutMs < 0) {
            throw new IllegalArgumentException("idleTimeoutMs must be non-negative");
        }
        this.idleTimeoutMs = idleTimeoutMs;
    }

    /** Whether wildcard listeners preserve the local destination of each datagram. */
    public boolean isPacketInfoEnabled() {
        return this.packetInfoEnabled;
    }

    /**
     * Enable per-destination channels and replies from the same local address on wildcard listeners.
     * Disabled by default. Requires the native UDP bridge when binding a wildcard address.
     * Encrypted QUIC wildcard listeners always require packet info.
     */
    public void setPacketInfoEnabled(boolean packetInfoEnabled) {
        this.packetInfoEnabled = packetInfoEnabled;
    }

    /**
     * Return the maximum receive packet size in bytes.
     * @return the receive packet size, or null to fall back to the socket receive buffer size
     */
    public Integer getRcvPacketSize() {
        return this.rcvPacketSize;
    }

    /**
     * Set the maximum receive packet size in bytes.
     * @param rcvPacketSize the receive packet size
     */
    public void setRcvPacketSize(Integer rcvPacketSize) {
        this.rcvPacketSize = rcvPacketSize;
    }

    /**
     * Return whether the receive side accepts datagrams only from the connected remote address.
     * @return true when only datagrams from the configured remote address are accepted
     */
    public boolean isRcvRemoteOnly() {
        return this.rcvRemoteOnly;
    }

    /**
     * Configure a plain UDP client before connecting. By default only datagrams from the
     * configured peer are accepted. With false, any sender can deliver payloads to the same
     * pipeline. The configured remote address remains the destination of all sends.
     * @param rcvRemoteOnly whether only datagrams from the configured remote address are accepted
     */
    public void setRcvRemoteOnly(boolean rcvRemoteOnly) {
        this.rcvRemoteOnly = rcvRemoteOnly;
    }

    /**
     * Return the retry count after a write timeout.
     * @return the retry count, where 0 means no retry
     */
    public int getSndWriteRetryCount() {
        return this.sndWriteRetryCount;
    }

    /**
     * Set the retry count after a write timeout.
     * @param sndWriteRetryCount the retry count
     */
    public void setSndWriteRetryCount(int sndWriteRetryCount) {
        this.sndWriteRetryCount = sndWriteRetryCount;
    }

    /**
     * Return the interval between two write retries in milliseconds.
     * @return the retry interval
     */
    public int getSndWriteRetryIntervalMs() {
        return this.sndWriteRetryIntervalMs;
    }

    /**
     * Set the interval between two write retries in milliseconds.
     * @param sndWriteRetryIntervalMs the retry interval
     */
    public void setSndWriteRetryIntervalMs(int sndWriteRetryIntervalMs) {
        this.sndWriteRetryIntervalMs = sndWriteRetryIntervalMs;
    }
}
