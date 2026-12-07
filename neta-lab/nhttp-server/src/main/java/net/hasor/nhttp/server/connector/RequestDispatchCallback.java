/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;

/**
 * Callback interface from the Connector layer to the Container layer.
 *
 * <p>All methods are invoked on the <b>neta IO thread</b>. Implementations must return quickly
 * and must not perform any blocking I/O or heavy computation directly. Thread switching into the
 * worker pool is the responsibility of the implementation (typically {@code RequestManager}).</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public interface RequestDispatchCallback {

    /**
     * Called when the HTTP request line <em>and all request headers</em> have been fully received.
     * The body arrives asynchronously via {@code bodyChannel} after this call returns.
     * <p>On successful return the receiver owns the request line and combined headers until
     * processing finishes, independently of body consumption. Release both after their last
     * use and close the body channel when it is no longer needed. If this callback throws,
     * the connector releases the metadata and closes the body; the receiver must not continue
     * using them. A failure in the separate {@link #onHttpContinue} callback does not transfer
     * metadata ownership back to the connector.</p>
     *
     * @param context        neta protocol context for this stream / connection
     * @param requestLine    HTTP request line (method, URI, protocol version)
     * @param requestHeaders all HTTP request headers (combined from one or more header blocks)
     * @param bodyChannel    streaming channel for the request body; the IO thread will push
     *                       subsequent {@code HttpContent} chunks into it
     * @param responseSink   protocol-aware response writer, pre-configured for this stream
     * @param channel        underlying network channel
     * @param secure         {@code true} if the connection uses TLS
     */
    void onHttpRequest(ProtoContext context, HttpRequest requestLine, HttpHeaders requestHeaders, //
            BodyChannel bodyChannel, ResponseSink responseSink, //
            NetChannel channel, boolean secure);

    /**
     * Schedules the automatic 100 response after request admission. The body identifies the
     * dispatched request. HTTP/1 containers must wait for earlier final responses; HTTP/2
     * streams can respond independently. The action retains no header or content buffers and
     * suppresses sending once this request's final response or rejection has already begun.
     */
    default void onHttpContinue(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
        response.run();
    }

    /**
     * Schedules a connector-owned rejection. Containers that admit pipelined HTTP/1 requests
     * must place the action at the rejected request's position, after earlier responses.
     * The body identifies an already-dispatched request; null denotes rejection before dispatch.
     * The action retains no request headers or body buffers and must run at most once.
     */
    default void onHttpRejected(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
        response.run();
    }

    /**
     * Notifies the container that an unfinished exchange can no longer produce a response.
     * The sink identifies the request even after its entire body has been received. Pending
     * work must be canceled; callbacks already running retain ownership until they return.
     */
    default void onHttpCancelled(NetChannel channel, ResponseSink responseSink) {
    }

    /**
     * Called when a WebSocket handshake has completed.
     *
     * @param context neta protocol context
     * @param event   handshake event containing the upgrade request/response details
     * @param channel underlying network channel
     * @param secure  {@code true} if the connection uses TLS
     */
    void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, //
            NetChannel channel, boolean secure);

    /**
     * Called when a new TCP connection has been established.
     * Invoked after TLS (if any) but before the first request arrives.
     *
     * @param channel the newly connected channel
     */
    void onConnectionOpen(NetChannel channel);

    /**
     * Called when a TCP connection has been closed (either by the client or the server).
     *
     * @param channel the closed channel
     */
    void onConnectionClose(NetChannel channel);
}
