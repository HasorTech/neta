/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.nhttp.client.WebSocket;
import net.hasor.nhttp.client.WebSocketListener;
import net.hasor.nhttp.request.Request;

/** Delivers listener events and coordinates local and peer close notifications for a client session. */
abstract class AbstractClientWebSocket implements WebSocket {
    private final Request           request;
    private final WebSocketListener listener;
    private final AtomicBoolean     open            = new AtomicBoolean(true);
    private final AtomicBoolean     closingNotified = new AtomicBoolean(false);
    private final AtomicBoolean     closedNotified  = new AtomicBoolean(false);

    protected AbstractClientWebSocket(Request request, WebSocketListener listener) {
        this.request = request;
        this.listener = listener;
    }

    @Override
    public Request request() {
        return this.request;
    }

    @Override
    public boolean isOpen() {
        return this.open.get() && this.isTransportOpen();
    }

    abstract boolean isTransportOpen();

    @Override
    public void close() throws IOException {
        this.close(1000, "normal closure");
    }

    @Override
    public void close(int statusCode, String reason) throws IOException {
        if (this.open.compareAndSet(true, false)) {
            this.fireClosing(statusCode, reason);
        }

        try {
            this.closeTransport(statusCode, reason);
        } finally {
            this.fireClosed(statusCode, reason);
        }
    }

    abstract void closeTransport(int statusCode, String reason) throws IOException;

    final void markClosed() {
        this.open.set(false);
    }

    // Listener failures must not interrupt the transport callback or suppress its cleanup.
    final void fireOpen() {
        try {
            this.listener.onOpen(this);
        } catch (Throwable ignored) {
        }
    }

    final void fireText(String message) {
        try {
            this.listener.onText(this, message);
        } catch (Throwable ignored) {
        }
    }

    final void fireBinary(byte[] data) {
        try {
            this.listener.onBinary(this, data);
        } catch (Throwable ignored) {
        }
    }

    final void firePing(byte[] data) {
        try {
            this.listener.onPing(this, data);
        } catch (Throwable ignored) {
        }
    }

    final void firePong(byte[] data) {
        try {
            this.listener.onPong(this, data);
        } catch (Throwable ignored) {
        }
    }

    final void fireClosing(int statusCode, String reason) {
        if (this.closingNotified.compareAndSet(false, true)) {
            try {
                this.listener.onClosing(this, statusCode, reason);
            } catch (Throwable ignored) {
            }
        }
    }

    final void fireClosed(int statusCode, String reason) {
        this.open.set(false);
        if (this.closedNotified.compareAndSet(false, true)) {
            try {
                this.listener.onClosed(this, statusCode, reason);
            } catch (Throwable ignored) {
            }
        }
    }

    final void fireFailure(Throwable error) {
        try {
            this.listener.onFailure(this, error);
        } catch (Throwable ignored) {
        }
    }

    final void ensureOpen() throws IOException {
        if (!this.isOpen()) {
            throw new IOException("websocket is closed");
        }
    }
}
