/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http3.plain;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3FrameDuplex;
import net.hasor.neta.codec.http.h3.Http3ObjectDuplex;
import net.hasor.neta.codec.http.h3.Http3Settings;

/** 演示请求处理与响应发送。 */
final class PlainHttp3Server {
    static int listen(NetManager neta) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = QuicProvider.newConfig();
        System.out.println("Neta private plaintext QUIC");
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);
        var settings = Http3Settings.defaultLocalSettings(true);

        //
        ProtoInitializer initializer = new Http3ConnectionHandler(settings, ctx -> {
            ctx.addLast("quic-bytes", new QuicMessageByteBufDuplex());
            ctx.addLast("h3-frame", new Http3FrameDuplex(true, settings));
            ctx.addLast("h3-object", new Http3ObjectDuplex(true, settings));
            ctx.addLast("aggregator", new HttpServerDuplexAggregator(1_048_576));
        });

        //
        neta.subscribe(PlayLoad::isInbound, payload -> {
            if (!payload.isSuccess()) {
                System.err.println(payload.getError());
            } else if (payload.getData() instanceof FullHttpRequest request) {
                try {
                    System.out.println(request.protocolVersion() + " " + request.method() + " " + request.uri());
                    byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
                    var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                    response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
                    var channel = (NetChannel) payload.getSource();
                    channel.sendData(response);
                } finally {
                    request.release();
                }
            }
        });

        return neta.bind(address, initializer, soConfig).getListenPort();
    }
}
