/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1EncoderStateTestSupport extends AbstractHttpTest {
    public static Collection<Object[]> roles() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    final boolean request;

    Http1EncoderStateTestSupport(boolean request) {
        this.request = request;
    }

    HttpObject start() {
        return start(HttpVersion.HTTP_1_1);
    }

    HttpObject start(HttpVersion version) {
        return request ? new DefaultHttpRequest(version, HttpMethod.POST, "/") : new DefaultHttpResponse(version, HttpStatus.OK);
    }

    HttpHeaders fields(String name, String value) {
        return new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.HOST, "example.test").addHeader(name, value);
    }

    HttpHeaders full(String body, String length) {
        HttpHeaders message = request ? new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", ascii(body)) : new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii(body));
        message.addHeader(HttpHeaderNames.HOST, "example.test");
        if (length != null) {
            message.addHeader(HttpHeaderNames.CONTENT_LENGTH, length);
        }
        return message;
    }

    final class Harness implements AutoCloseable {
        private final ProtoQueue<HttpObject>            src     = new ProtoQueue<>(8);
        private final ProtoQueue<ByteBuf>               dst     = new ProtoQueue<>(32);
        private       ProtoContext                      context;
        private final ProtoHandler<HttpObject, ByteBuf> encoder = request ? new HttpRequestEncoder() {
            @Override
            public void onInit(String name, int size, ProtoContext context) {
                super.onInit(name, size, context);
                Harness.this.context = context;
            }
        } : new HttpResponseEncoder() {
            @Override
            public void onInit(String name, int size, ProtoContext context) {
                super.onInit(name, size, context);
                Harness.this.context = context;
            }
        };
        final         VirtualPipe                       pipe;

        Harness(NetManager neta) throws Throwable {
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("http", encoder), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
        }

        String send(HttpObject message) throws Throwable {
            assertTrue(src.offerMessage(message));
            encoder.onMessage(context, src, dst);
            StringBuilder result = new StringBuilder();
            while (dst.hasMore()) {
                ByteBuf part = dst.takeMessage();
                try {
                    result.append(part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    part.release();
                }
            }

            return result.toString();
        }

        void reject(HttpObject message) throws Throwable {
            ByteBuf body = message instanceof HttpContent ? ((HttpContent) message).content() : null;
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            assertTrue(src.offerMessage(message));

            try {
                encoder.onMessage(context, src, dst);
                fail("invalid staged message accepted");
            } catch (HttpProtocolException expected) {
                assertFalse(dst.hasMore(), "invalid object published output");
                assertFalse(src.hasMore());
                if (body != null && body != ByteBuf.EMPTY) {
                    assertEquals(0, body.refCnt());
                    before--;
                }
                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        }

        @Override
        public void close() {
            pipe.channel().closeNow();
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }
}
