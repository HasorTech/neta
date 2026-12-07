/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.LastHttpContent;

/** Stream view whose EOF requires a consumed, successful HTTP terminal object. */
final class BodyChannelInputStream extends InputStream {
    private final InternalBodyChannel bodyChannel;
    private final long                timeoutMillis;
    private       HttpContent         currentChunk;
    private       ByteBuf             currentContent;
    private       boolean             terminal;
    private       boolean             closed;

    BodyChannelInputStream(InternalBodyChannel bodyChannel, long timeoutMillis) {
        this.bodyChannel = bodyChannel;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public int read() throws IOException {
        return prepareContent() ? this.currentContent.readByte() & 0xff : -1;
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        if (length == 0) {
            return 0;
        }
        if (!prepareContent()) {
            return -1;
        }

        int count = Math.min(length, this.currentContent.readableBytes());
        this.currentContent.readBytes(bytes, offset, count);
        return count;
    }

    private boolean prepareContent() throws IOException {
        if (this.closed) {
            throw new IOException("Request body stream is closed");
        }

        while (this.currentContent == null || this.currentContent.readableBytes() == 0) {
            releaseCurrentChunk();
            if (this.terminal) {
                return false;
            }

            HttpContent chunk;
            try {
                chunk = this.bodyChannel.read(this.timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new HttpProtocolException(HttpStatus.SERVICE_UNAVAILABLE, "Request body read interrupted", e);
            }
            if (chunk == null) {
                if (this.bodyChannel.isClosed()) {
                    throw new HttpProtocolException("Request body closed before its terminal content", new EOFException("Incomplete request body"));
                }
                throw new HttpProtocolException(HttpStatus.REQUEST_TIMEOUT, "Request body read timed out", new SocketTimeoutException("Incomplete request body"));
            }

            this.currentChunk = chunk;
            if (chunk.isBad()) {
                throw new HttpProtocolException("Invalid request body: " + chunk.badReason());
            }

            this.currentContent = chunk.content();
            this.terminal = chunk instanceof LastHttpContent;
        }

        return true;
    }

    private void releaseCurrentChunk() {
        HttpContent chunk = this.currentChunk;
        this.currentChunk = null;
        this.currentContent = null;
        if (chunk != null) {
            chunk.release();
        }
    }

    @Override
    public void close() {
        this.closed = true;
        releaseCurrentChunk();
    }
}
