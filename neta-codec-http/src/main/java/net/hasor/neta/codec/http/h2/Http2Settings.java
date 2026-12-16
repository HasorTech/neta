/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Base64;
import net.hasor.neta.channel.ProtoConfig;

/**
 * HTTP/2 SETTINGS parameters and local connection receive-credit policy.
 * SETTINGS parameters follow RFC 9113 Section 6.5.2; local connection credit is
 * advertised separately with WINDOW_UPDATE and is never serialized as a setting.
 * <p>
 * Settings parameters control connection-level behavior such as flow control, header table size,
 * and concurrency limits.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
public class Http2Settings {
    /** SETTINGS_HEADER_TABLE_SIZE (0x01), the HPACK header table size, defaulting to 4096. */
    public static final int         SETTINGS_HEADER_TABLE_SIZE       = 0x01;
    /** SETTINGS_ENABLE_PUSH (0x02), the server push switch, defaulting to 1 (enabled). */
    public static final int         SETTINGS_ENABLE_PUSH             = 0x02;
    /** SETTINGS_MAX_CONCURRENT_STREAMS (0x03), the maximum concurrent stream count, unlimited by default. */
    public static final int         SETTINGS_MAX_CONCURRENT_STREAMS  = 0x03;
    /** SETTINGS_INITIAL_WINDOW_SIZE (0x04), the initial flow-control window size, defaulting to 65535. */
    public static final int         SETTINGS_INITIAL_WINDOW_SIZE     = 0x04;
    /** SETTINGS_MAX_FRAME_SIZE (0x05), the maximum frame payload size, defaulting to 16384. */
    public static final int         SETTINGS_MAX_FRAME_SIZE          = 0x05;
    /** SETTINGS_MAX_HEADER_LIST_SIZE (0x06), the maximum header list size, unlimited by default. */
    public static final int         SETTINGS_MAX_HEADER_LIST_SIZE    = 0x06;
    /** SETTINGS_ENABLE_CONNECT_PROTOCOL (0x08), the RFC 8441 extended CONNECT capability flag, disabled by default. */
    public static final int         SETTINGS_ENABLE_CONNECT_PROTOCOL = 0x08;
    /** Default values defined by RFC 9113. */
    private             long        headerTableSize                  = 4096;
    private             boolean     enablePush                       = true;
    private             long        maxConcurrentStreams             = Long.MAX_VALUE;
    private             int         initialWindowSize                = 65535;
    private             int         connectionWindowSize             = 65535;
    private             int         maxFrameSize                     = 16384;
    private             long        maxHeaderListSize                = Long.MAX_VALUE;
    private             boolean     enableConnectProtocol;
    // Local codec options, never sent in SETTINGS.
    private             boolean     ignoreResponseTe;
    private             ProtoConfig streamQueues                     = ProtoConfig.DEFAULT;

    public Http2Settings() {
    }

    /**
     * Copy constructor.
     * @param other the source settings
     */
    public Http2Settings(Http2Settings other) {
        this.headerTableSize = other.headerTableSize;
        this.enablePush = other.enablePush;
        this.maxConcurrentStreams = other.maxConcurrentStreams;
        this.initialWindowSize = other.initialWindowSize;
        this.ignoreResponseTe = other.ignoreResponseTe;
        this.streamQueues = other.streamQueues;
        this.connectionWindowSize = other.connectionWindowSize;
        this.maxFrameSize = other.maxFrameSize;
        this.maxHeaderListSize = other.maxHeaderListSize;
        this.enableConnectProtocol = other.enableConnectProtocol;
    }

    /**
     * Builds the default local settings.
     * @param serverMode whether server mode is used
     * @return the default settings
     */
    public static Http2Settings defaultLocalSettings(boolean serverMode) {
        return defaultLocalSettings(serverMode, 4096, 8192, 65535);
    }

    /**
     * Builds the default local settings.
     * @param serverMode whether server mode is used
     * @param maxHeaderListSize the maximum header list size
     * @param initialWindowSize the initial window size
     * @return the default settings
     */
    public static Http2Settings defaultLocalSettings(boolean serverMode, long maxHeaderListSize, int initialWindowSize) {
        return defaultLocalSettings(serverMode, 4096, maxHeaderListSize, initialWindowSize);
    }

    /**
     * Builds the default local settings.
     * @param serverMode whether server mode is used
     * @param headerTableSize the header table size
     * @param maxHeaderListSize the maximum header list size
     * @param initialWindowSize the initial window size
     * @return the default settings
     */
    public static Http2Settings defaultLocalSettings(boolean serverMode, long headerTableSize, long maxHeaderListSize, int initialWindowSize) {
        Http2Settings settings = new Http2Settings();
        settings.headerTableSize(headerTableSize);
        settings.maxHeaderListSize(maxHeaderListSize);
        settings.initialWindowSize(Math.max(initialWindowSize, 65535));
        if (serverMode) {
            settings.enablePush(false);
            settings.maxConcurrentStreams(100L);
            settings.enableConnectProtocol(true);
        }
        return settings;
    }

    /**
     * Returns the header table size.
     */
    public long headerTableSize() {
        return headerTableSize;
    }

    /**
     * Sets the header table size.
     * @param value the new value
     * @return the current settings instance
     */
    public Http2Settings headerTableSize(long value) {
        if (value < 0 || value > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("invalid HEADER_TABLE_SIZE: " + value);
        }

        this.headerTableSize = value;
        return this;
    }

    /**
     * Returns whether push is enabled.
     */
    public boolean enablePush() {
        return enablePush;
    }

    /**
     * Sets whether push is enabled.
     * @param value whether push is enabled
     * @return the current settings instance
     */
    public Http2Settings enablePush(boolean value) {
        this.enablePush = value;
        return this;
    }

    /**
     * Returns the maximum concurrent stream count.
     */
    public long maxConcurrentStreams() {
        return maxConcurrentStreams;
    }

    /**
     * Sets the maximum concurrent stream count.
     * @param value the new value
     * @return the current settings instance
     */
    public Http2Settings maxConcurrentStreams(long value) {
        if (value < 0 || value > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("invalid MAX_CONCURRENT_STREAMS: " + value);
        }

        this.maxConcurrentStreams = value;
        return this;
    }

    /**
     * Returns the local connection receive window. It is advertised by WINDOW_UPDATE on stream
     * zero, independently of SETTINGS_INITIAL_WINDOW_SIZE. Preserve the previous behavior where
     * a larger initial stream window also increased the connection window.
     */
    public int connectionWindowSize() {
        return Math.max(65535, Math.max(this.connectionWindowSize, this.initialWindowSize));
    }

    /**
     * Configure local connection credit without increasing any stream's receive capacity.
     * @param value connection receive window, from 65535 through Integer.MAX_VALUE
     * @return this settings object
     */
    public Http2Settings connectionWindowSize(int value) {
        if (value < 65535) {
            throw new IllegalArgumentException("invalid connection receive window: " + value);
        }

        this.connectionWindowSize = value;
        return this;
    }

    /**
     * Returns the initial window size.
     */
    public int initialWindowSize() {
        return initialWindowSize;
    }

    /**
     * Sets the initial window size.
     * @param value the new value
     * @return the current settings instance
     */
    public Http2Settings initialWindowSize(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("invalid INITIAL_WINDOW_SIZE: " + value);
        }

        this.initialWindowSize = value;
        return this;
    }

    /**
     * Returns the maximum frame size.
     */
    public int maxFrameSize() {
        return maxFrameSize;
    }

    /**
     * Sets the maximum frame size.
     * @param value the new value
     * @return the current settings instance
     */
    public Http2Settings maxFrameSize(int value) {
        if (value < 16384 || value > 16777215) {
            throw new IllegalArgumentException("invalid MAX_FRAME_SIZE: " + value + " (must be 16384..16777215)");
        }

        this.maxFrameSize = value;
        return this;
    }

    /**
     * Returns the maximum header list size.
     */
    public long maxHeaderListSize() {
        return maxHeaderListSize;
    }

    /**
     * Returns whether RFC 8441 extended CONNECT is enabled.
     */
    public boolean enableConnectProtocol() {
        return enableConnectProtocol;
    }

    /**
     * Sets whether RFC 8441 extended CONNECT is enabled.
     * @param value whether extended CONNECT should be advertised
     * @return the current settings instance
     */
    public Http2Settings enableConnectProtocol(boolean value) {
        this.enableConnectProtocol = value;
        return this;
    }

    /**
     * Sets the maximum header list size.
     * @param value the new value
     * @return the current settings instance
     */
    public Http2Settings maxHeaderListSize(long value) {
        if (value < 0 || value > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("invalid MAX_HEADER_LIST_SIZE: " + value);
        }

        this.maxHeaderListSize = value;
        return this;
    }

    /**
     * Applies a setting by its SETTINGS parameter ID.
     * Unknown settings are silently ignored as required by RFC 9113.
     * @param id the setting ID
     * @param value the setting value
     */
    public void applySetting(int id, long value) {
        switch (id) {
            case SETTINGS_HEADER_TABLE_SIZE:
                headerTableSize(value);
                break;
            case SETTINGS_ENABLE_PUSH:
                if (value != 0 && value != 1) {
                    throw new IllegalArgumentException("invalid ENABLE_PUSH: " + value);
                }
                enablePush(value != 0);
                break;
            case SETTINGS_MAX_CONCURRENT_STREAMS:
                maxConcurrentStreams(value);
                break;
            case SETTINGS_INITIAL_WINDOW_SIZE:
                if (value < 0 || value > Integer.MAX_VALUE) {
                    throw new IllegalArgumentException("invalid INITIAL_WINDOW_SIZE: " + value);
                }
                initialWindowSize((int) value);
                break;
            case SETTINGS_MAX_FRAME_SIZE:
                if (value < 16384 || value > 16777215) {
                    throw new IllegalArgumentException("invalid MAX_FRAME_SIZE: " + value);
                }
                maxFrameSize((int) value);
                break;
            case SETTINGS_MAX_HEADER_LIST_SIZE:
                maxHeaderListSize(value);
                break;
            case SETTINGS_ENABLE_CONNECT_PROTOCOL:
                if (value != 0 && value != 1) {
                    throw new IllegalArgumentException("invalid ENABLE_CONNECT_PROTOCOL: " + value);
                }
                enableConnectProtocol(value != 0);
                break;
            default:
                // Unknown settings MUST be ignored (RFC 9113, Section 6.5.2)
                break;
        }
    }

    @FunctionalInterface
    interface EntryConsumer {
        void accept(int id, long value);
    }

    static void forEachEntry(byte[] payload, int offset, int length, EntryConsumer consumer) {
        int end = offset + length;
        for (int i = offset; i < end; i += 6) {
            int id = (Byte.toUnsignedInt(payload[i]) << 8) | Byte.toUnsignedInt(payload[i + 1]);
            long value = Integer.toUnsignedLong(Http2Frame.readInt(payload, i + 2));
            consumer.accept(id, value);
        }
    }

    /** HTTP2-Settings uses the same payload as the connection preface. */
    public String toUpgradeHeader() {
        byte[] payload = Http2ObjectEncoder.localSettingsFrame(this).payload();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(payload);
    }

    @Override
    public String toString() {
        return "Http2Settings{" + "headerTableSize=" + headerTableSize + ", enablePush=" + enablePush + ", maxConcurrentStreams=" + maxConcurrentStreams + ", initialWindowSize=" + initialWindowSize + ", connectionWindowSize=" + this.connectionWindowSize() + ", maxFrameSize=" + maxFrameSize + ", maxHeaderListSize=" + maxHeaderListSize + ", enableConnectProtocol=" + enableConnectProtocol + '}';
    }

    public boolean ignoreResponseTe() {
        return this.ignoreResponseTe;
    }

    /** Discard only te: trailers in initial client response headers. */
    public Http2Settings ignoreResponseTe(boolean value) {
        this.ignoreResponseTe = value;
        return this;
    }

    public ProtoConfig streamQueues() {
        return this.streamQueues;
    }

    public Http2Settings streamQueues(ProtoConfig value) {
        this.streamQueues = java.util.Objects.requireNonNull(value);
        return this;
    }
}
