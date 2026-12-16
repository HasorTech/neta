/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.routing;
import java.util.Objects;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ContextImpl;
import net.hasor.neta.codec.http.h2.Http2Settings;
import net.hasor.neta.codec.ssl.SslContext;

/** Upgrades the first HTTP/1.1 request. The HTTP codec validates 101 and preserves trailing bytes. */
public final class H2CUpgradeClientDuplex implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private final ProtoRoutingControl control;
    private final Http2Settings       settings;
    private final Future<HttpVersion> ready;
    private       Phase               phase = Phase.SEND_REQUEST;

    // A response can span multiple queue turns. Only its last part commits the route.
    private enum Phase {
        SEND_REQUEST,
        WAIT_RESPONSE,
        FORWARD_HTTP1,
        CONSUME_101,
        FINISHED
    }

    public H2CUpgradeClientDuplex(ProtoRoutingControl control, Http2Settings settings, Future<HttpVersion> ready) {
        this.control = Objects.requireNonNull(control);
        this.settings = new Http2Settings(settings);
        this.ready = Objects.requireNonNull(ready);
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
        if (context.context(SslContext.class) != null) {
            throw new IllegalStateException("h2c requires cleartext");
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean inbound, ProtoRcvQueue<HttpObject> input, ProtoSndQueue<HttpObject> output, ProtoRcvQueue<HttpObject> writes, ProtoSndQueue<HttpObject> wire) {
        if (!inbound) {
            if (this.phase != Phase.FINISHED && writes.hasMore()) {
                if (this.phase != Phase.SEND_REQUEST || !wire.hasSlot()) {
                    return ProtoStatus.Stop;
                }
                if (!(writes.peekMessage() instanceof FullHttpRequest request) || !HttpVersion.HTTP_1_1.equals(request.protocolVersion())) {
                    throw new HttpProtocolStateException("h2c requires a full HTTP/1.1 request");
                }
                if (request.containsHeader(HttpHeaderNames.UPGRADE) || request.containsHeader(HttpHeaderNames.HTTP2_SETTINGS)) {
                    throw new HttpProtocolStateException("h2c upgrade headers are managed by the codec");
                }
                var options = HttpHeaderUtils.connectionOptions(request);
                if (options.contains(HttpHeaderValues.CLOSE)) {
                    throw new HttpProtocolStateException("Connection: close conflicts with h2c");
                }
                // Tomcat checks the Connection value for the literal "HTTP2-Settings".
                options.remove(HttpHeaderNames.HTTP2_SETTINGS);
                options.add("HTTP2-Settings");
                options.remove(HttpHeaderValues.UPGRADE);
                options.add("Upgrade");
                request.setHeader(HttpHeaderNames.CONNECTION, String.join(", ", options));
                request.setHeader(HttpHeaderNames.UPGRADE, "h2c");
                request.setHeader(HttpHeaderNames.HTTP2_SETTINGS, this.settings.toUpgradeHeader());
                this.phase = Phase.WAIT_RESPONSE;
                wire.offerMessage(writes.takeMessage());
                return ProtoStatus.Next;
            }
            return wire.offerMessage(writes) ? ProtoStatus.Next : ProtoStatus.Stop;
        }

        while (this.phase != Phase.FINISHED && input.hasMore()) {
            HttpObject part = input.peekMessage();
            if (part instanceof HttpResponse response) {
                int code = response.status().code();
                if (code == 101) {
                    this.phase = Phase.CONSUME_101;
                } else if (code >= 200) {
                    this.phase = Phase.FORWARD_HTTP1;
                }
            }
            if (this.phase != Phase.CONSUME_101) {
                if (!output.hasSlot()) {
                    return ProtoStatus.Stop;
                }
                output.offerMessage(input.takeMessage());
                if (this.phase == Phase.FORWARD_HTTP1 && part instanceof LastHttpContent) {
                    this.phase = Phase.FINISHED;
                    if (context.context(HttpContext.class).isClosingAfterResponse()) {
                        this.ready.failed(new HttpProtocolStateException("h2c refused and HTTP/1 connection closing"));
                    } else {
                        this.ready.completed(HttpVersion.HTTP_1_1);
                    }
                }
                continue;
            }

            // Only consume the 101 transaction. Any coalesced HTTP/2 bytes follow its end marker.
            boolean last = part instanceof LastHttpContent;
            input.takeMessage().release();
            if (last) {
                if (context.rootContext(Http2ContextImpl.class) == null) {
                    new Http2ContextImpl(false, this.settings).attach(context);
                }
                Http2ContextImpl.require(context).openH2cUpgradeStream(1);
                this.phase = Phase.FINISHED;
                this.control.switchRoute(HttpRouteKey.BRANCH_H2);
            }
        }
        return output.offerMessage(input) ? ProtoStatus.Next : ProtoStatus.Stop;
    }

    /** Transfer ownership between the HTTP/1 transparent path and the HTTP/2 frame codec. */
    public static ProtoDuplex<HttpByteBuf, ByteBuf, ByteBuf, HttpByteBuf> tunnel() {
        return (context, inbound, input, output, writes, wire) -> {
            if (inbound) {
                while (input.hasMore() && output.hasSlot()) {
                    HttpByteBuf bytes = input.takeMessage();
                    output.offerMessage(bytes.transferContent());
                    bytes.release();
                }
            } else {
                while (writes.hasMore() && wire.hasSlot()) {
                    wire.offerMessage(HttpObjectUtils.wrapBytes(writes.takeMessage(), 0));
                }
            }
            return ProtoStatus.Next;
        };
    }
}
