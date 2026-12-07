/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1EncoderResponseHeaderRulesTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void upgradeRequiredResponseMustAdvertiseAtLeastOneProtocol() throws Throwable {
        DefaultFullHttpResponse valid = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.UPGRADE_REQUIRED, ascii("next"));
        valid.setHeader("Content-Length", "4");
        valid.setHeader("Upgrade", "example/2, example/1");
        valid.setHeader("Connection", "upgrade");
        String wire = encoded(false, valid);
        assertTrue(wire.contains("Upgrade: example/2, example/1\r\n"), wire);
        assertTrue(wire.endsWith("\r\n\r\nnext"), wire);

        for (String protocols : new String[] { null, "", "example/2" }) {
            DefaultFullHttpResponse incomplete = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.UPGRADE_REQUIRED, ascii("next"));
            incomplete.setHeader("Content-Length", "4");
            if (protocols != null) {
                incomplete.setHeader("Upgrade", protocols);
            }
            if (StringUtils.isEmpty(protocols)) {
                incomplete.setHeader("Connection", "upgrade");
            }
            rejected(false, incomplete);
        }

        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
            free(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.UPGRADE_REQUIRED)));
            expectRejection(pipe, new DefaultLastHttpHeaders().addHeader("Content-Length", "0"));
            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
        });
    }

    @Test
    public void authenticationStatusRequiresMatchingChallengeInInitialFields() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (HttpStatus status : List.of(HttpStatus.UNAUTHORIZED, HttpStatus.PROXY_AUTHENTICATION_REQUIRED)) {
                String field = status == HttpStatus.UNAUTHORIZED ? "WWW-Authenticate" : "Proxy-Authenticate";
                String other = status == HttpStatus.UNAUTHORIZED ? "Proxy-Authenticate" : "WWW-Authenticate";
                String challenge = "Digest realm=\"a,b\", nonce=\"ticket\", Bearer abc/1==";
                String extension = "Custom";
                DefaultFullHttpResponse valid = new DefaultFullHttpResponse(version, status, ascii("denied"));
                valid.addHeader("Content-Length", "6");
                valid.addHeader(field, challenge).addHeader(field, extension);
                String wire = encoded(false, valid);
                assertTrue(wire.contains(field + ": " + challenge + "\r\n" + field + ": " + extension + "\r\n"), wire);
                for (String invalid : new String[] { null, "", ", ,", "Basic realm=\"open", "Digest realm=\"a\", REALM=\"b\"", "Basic realm=bare" }) {
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(version, status, ascii("denied"));
                    response.addHeader("Content-Length", "6");
                    response.addHeader(other, "Basic realm=\"wrong role\"");
                    if (invalid != null) {
                        response.addHeader(field, invalid);
                    }
                    rejected(false, response);
                }

                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                    String staged = text(sendAndOutBound(pipe, new DefaultHttpResponse(version, status), new DefaultHttpHeaders().addHeader(field, challenge), new DefaultLastHttpHeaders().addHeader("Content-Length", "0"), new DefaultLastHttpContent(ByteBuf.EMPTY)));
                    assertTrue(staged.contains(field + ": " + challenge + "\r\n"), staged);
                });

                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                    free(sendAndOutBound(pipe, new DefaultHttpResponse(version, status)));
                    expectRejection(pipe, new DefaultLastHttpHeaders().addHeader("Content-Length", "0"));
                });
            }
        }
    }
}
