/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.nhttp.client.WebSocketListener;
import net.hasor.nhttp.request.Request;

/**
 * WebSocket adapter backed by JDK HttpClient's websocket implementation.
 * @author 赵永春 (zyc@hasor.net)
 */
class JdkWebSocket extends AbstractClientWebSocket {
    private final java.net.http.WebSocket webSocket;
    private final String                  subProtocol;
    private final long                    writeTimeoutMillis;

    JdkWebSocket(Request request, java.net.http.WebSocket webSocket, WebSocketListener listener, long writeTimeoutMillis) {
        super(request, listener);

        this.webSocket = webSocket;
        this.subProtocol = webSocket.getSubprotocol();
        this.writeTimeoutMillis = writeTimeoutMillis;
    }

    @Override
    public long streamId() {
        // The JDK WebSocket API does not expose the transport stream ID.
        return -1L;
    }

    @Override
    public String subProtocol() {
        return this.subProtocol;
    }

    @Override
    boolean isTransportOpen() {
        return !this.webSocket.isInputClosed() && !this.webSocket.isOutputClosed();
    }

    @Override
    public void sendText(String message) throws IOException {
        this.ensureOpen();
        try {
            this.webSocket.sendText(StringUtils.defaultString(message), true).get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw ClientRuntime.asIOException(e);
        }
    }

    @Override
    public void sendBinary(byte[] data) throws IOException {
        this.ensureOpen();
        try {
            this.webSocket.sendBinary(ByteBuffer.wrap(data == null ? new byte[0] : data), true).get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw ClientRuntime.asIOException(e);
        }
    }

    @Override
    public void sendPing(byte[] data) throws IOException {
        this.ensureOpen();
        try {
            this.webSocket.sendPing(ByteBuffer.wrap(data == null ? new byte[0] : data)).get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw ClientRuntime.asIOException(e);
        }
    }

    @Override
    public void sendPong(byte[] data) throws IOException {
        this.ensureOpen();
        try {
            this.webSocket.sendPong(ByteBuffer.wrap(data == null ? new byte[0] : data)).get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw ClientRuntime.asIOException(e);
        }
    }

    @Override
    void closeTransport(int statusCode, String reason) throws IOException {
        try {
            this.webSocket.sendClose(statusCode, StringUtils.defaultString(reason)).get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw ClientRuntime.asIOException(e);
        }
    }
}
