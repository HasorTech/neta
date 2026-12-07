/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server;

/** Immutable budgets for response bodies awaiting encoding and cooperative transport admission. */
public final class ResponseOutputLimits {
    public static final ResponseOutputLimits DEFAULT = builder().build();
    private final       int                  responsePendingBytes;
    private final       int                  connectionPendingBytes;
    private final       int                  chunkBytes;
    private final       long                 encodedHighWatermark;
    private final       long                 writeTimeoutMillis;

    private ResponseOutputLimits(Builder builder) {
        boolean invalidPendingLimits = builder.chunkBytes <= 0 || builder.responsePendingBytes < builder.chunkBytes || builder.connectionPendingBytes < builder.responsePendingBytes;
        if (invalidPendingLimits || builder.encodedHighWatermark < builder.chunkBytes || builder.writeTimeoutMillis < 0) {
            throw new IllegalArgumentException("require 0 < chunk <= response <= connection, encoded >= chunk, timeout >= 0");
        }

        this.responsePendingBytes = builder.responsePendingBytes;
        this.connectionPendingBytes = builder.connectionPendingBytes;
        this.chunkBytes = builder.chunkBytes;
        this.encodedHighWatermark = builder.encodedHighWatermark;
        this.writeTimeoutMillis = builder.writeTimeoutMillis;
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getResponsePendingBytes() {
        return this.responsePendingBytes;
    }

    public int getConnectionPendingBytes() {
        return this.connectionPendingBytes;
    }

    public int getChunkBytes() {
        return this.chunkBytes;
    }

    /** Cooperative encoded-byte high watermark; low is half of high. Not a total heap limit. */
    public long getEncodedHighWatermark() {
        return this.encodedHighWatermark;
    }

    /** Maximum capacity or writer-lock wait; zero rejects immediately. I/O callers never wait. */
    public long getWriteTimeoutMillis() {
        return this.writeTimeoutMillis;
    }

    public static final class Builder {
        private int  responsePendingBytes   = 1024 * 1024;
        private int  connectionPendingBytes = 8 * 1024 * 1024;
        private int  chunkBytes             = 16 * 1024;
        private long encodedHighWatermark   = 1024 * 1024;
        private long writeTimeoutMillis     = 1000;

        private Builder() {
        }

        public Builder responsePendingBytes(int value) {
            this.responsePendingBytes = value;
            return this;
        }

        public Builder connectionPendingBytes(int value) {
            this.connectionPendingBytes = value;
            return this;
        }

        public Builder chunkBytes(int value) {
            this.chunkBytes = value;
            return this;
        }

        public Builder encodedHighWatermark(long value) {
            this.encodedHighWatermark = value;
            return this;
        }

        public Builder writeTimeoutMillis(long value) {
            this.writeTimeoutMillis = value;
            return this;
        }

        public ResponseOutputLimits build() {
            return new ResponseOutputLimits(this);
        }
    }
}
