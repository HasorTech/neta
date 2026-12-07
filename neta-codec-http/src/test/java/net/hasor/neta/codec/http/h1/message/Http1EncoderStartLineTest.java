/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1EncoderStartLineTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void wrappedResponsePreservesCustomStatusAccessors() throws Throwable {
        HttpStatus alternate = new HttpStatus(200, "Alternate");
        DefaultHttpResponse line = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK) {
            private int statusReads;

            @Override
            public HttpVersion protocolVersion() {
                this.statusReads = 0;
                return super.protocolVersion();
            }

            @Override
            public HttpStatus status() {
                return ++this.statusReads == 1 ? HttpStatus.OK : alternate;
            }
        };
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(line, ByteBuf.EMPTY);
        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
        assertTrue(encoded(false, response).startsWith("HTTP/1.1 200 Alternate\r\n"));
    }

    @Test
    public void customBufferCanChangeStatusAfterProtocolVersionIsWritten() throws Throwable {
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
        NetConfig config = new NetConfig();
        config.setBufAllocator(new BasicByteBufAllocator(false, 256, 256) {
            @Override
            public boolean isDirect() {
                return false;
            }

            @Override
            public ByteBuffer jvmBuffer(int capacity) {
                return ByteBuffer.allocate(capacity);
            }

            @Override
            public ByteBuf buffer(int capacity) {
                return new ByteBufProxy(super.buffer(capacity)) {
                    @Override
                    public int writeBytes(byte[] data, int offset, int length) {
                        if (length == 8 && data[offset] == 'H') {
                            response.status(new HttpStatus(201, "OK"));
                        }
                        return super.writeBytes(data, offset, length);
                    }
                };
            }
        });
        NetManager manager = new NetManager(config);
        try {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
            List<ByteBuf> output = sendAndOutBound(pipe, response);

            try {
                ByteBuf metadata = output.get(0);
                assertTrue(metadata.getString(0, metadata.readableBytes(), StandardCharsets.ISO_8859_1).startsWith("HTTP/1.1 201 OK\r\n"));
            } finally {
                free(output);
            }
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void onlyImplementedHttp1VersionsCanBeWritten() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_2_0, HttpVersion.HTTP_3_0, new HttpVersion("HTTP", 1, 2, true), new HttpVersion("OTHER", 1, 1, true), new HttpVersion("HTTP\r\nInjected", 1, 1, true) }) {
                HttpHeaders message = message(request);
                if (request) {
                    ((FullHttpRequest) message).protocolVersion(version);
                } else {
                    ((FullHttpResponse) message).protocolVersion(version);
                }
                rejected(request, message);
            }
        }
    }

    @Test
    public void requestTargetsAreValidatedBeforeByteConversion() throws Throwable {
        for (String target : new String[] { "", "relative/path", "/a b", "/a#fragment", "/a%xy", "/a\\b", "/a\r\nInjected", "/a\u010ab", "/a\u0080b", "http:///path", "http://user@host/path", "http://host:bad/path", "*" }) {
            FullHttpRequest message = (FullHttpRequest) message(true);
            message.uri(target);
            rejected(true, message);
        }
        for (String target : new String[] { "host", "host:", "host:0", "host:65536", "/path" }) {
            FullHttpRequest message = (FullHttpRequest) message(true);
            message.method(HttpMethod.CONNECT).uri(target);
            rejected(true, message);
        }
    }

    @Test
    public void validRequestTargetsKeepTheirEscapesAndSpelling() throws Throwable {
        for (String[] parts : new String[][] { { "/a%2Fb?q=%00", "example.test" }, { "http://example.test/a/../b", "example.test" }, { "https://[2001:db8::1]:443/p?q=v", "[2001:db8::1]:443" }, { "urn:example:document", "" } }) {
            String target = parts[0];
            FullHttpRequest message = (FullHttpRequest) message(true);
            message.uri(target);
            message.setHeader("Host", parts[1]);
            assertTrue(encoded(true, message).startsWith("POST " + target + " HTTP/1.1\r\n"));
        }
    }

    @Test
    public void longExtensionMethodsDoNotOverflowTheScratchArray() throws Throwable {
        for (int length : new int[] { 2047, 2048, 8192 }) {
            FullHttpRequest message = (FullHttpRequest) message(true);
            String method = "X".repeat(length);
            message.method(HttpMethod.valueOf(method));
            String wire = encoded(true, message);
            assertTrue(wire.startsWith(method + " /output HTTP/1.1\r\n"), wire);
        }
    }

    @Test
    public void statusReasonsRejectControlsAndNonOctetCharacters() throws Throwable {
        for (String reason : new String[] { "a\r\nInjected: yes", "a\0b", "a\nb", "a\rb", "a\u007fb", "a\u010ab", "a\ud800b" }) {
            FullHttpResponse message = (FullHttpResponse) message(false);
            message.status(HttpStatus.valueOf(200, reason));
            rejected(false, message);
        }
    }

    @Test
    public void reasonSetterCannotHideInvalidCharactersBehindACachedStatus() throws Throwable {
        for (String reason : new String[] { "a\r\nInjected: yes", "a\0b", "a\nb", "a\rb", "a\u007fb", "a\u010ab", "a\ud800b" }) {
            FullHttpResponse message = (FullHttpResponse) message(false);
            assertSame(HttpStatus.OK, message.status());
            message.reasonText(reason);
            rejected(false, message);
        }
    }

    @Test
    public void reasonSetterKeepsCustomAndAbsentReasonsOnTheWire() throws Throwable {
        for (String reason : new String[] { null, "", "Changed", "opaque\t\u0080\u00ff", "x".repeat(3000) + "\u00ff" }) {
            FullHttpResponse message = (FullHttpResponse) message(false);
            message.reasonText(reason);
            String wire = encoded(false, message);
            assertTrue(wire.startsWith("HTTP/1.1 200 " + (StringUtils.defaultString(reason)) + "\r\n"), wire);
        }
    }

    @Test
    public void statusReasonsPreserveOpaqueOctetsRegardlessOfLength() throws Throwable {
        for (String reason : new String[] { "", "opaque\t\u0080\u00ff", "x".repeat(3000) + "\u0080\u00ff" }) {
            FullHttpResponse message = (FullHttpResponse) message(false);
            message.status(HttpStatus.valueOf(200, reason));
            String wire = encoded(false, message);
            assertTrue(wire.startsWith("HTTP/1.1 200 " + reason + "\r\n"), wire);
        }
    }

    @Test
    public void senderDoesNotGenerateNonHttpStatusCodes() throws Throwable {
        for (int code : new int[] { 600, 700, 999 }) {
            FullHttpResponse message = (FullHttpResponse) message(false);
            message.status(HttpStatus.valueOf(code, "invalid"));
            rejected(false, message);
        }
    }
}
