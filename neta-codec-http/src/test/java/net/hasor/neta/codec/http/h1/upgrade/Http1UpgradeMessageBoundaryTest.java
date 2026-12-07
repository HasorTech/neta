/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1UpgradeMessageBoundaryTest extends Http1UpgradeConformanceTestSupport {
    public Http1UpgradeMessageBoundaryTest(boolean oneSlot) {
        super(oneSlot);
    }

    @Test
    public void clientFinishesHttpRequestBodyAfterEarly101BeforeSendingRawBytes() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            List<HttpObject> received = null;

            try {
                free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade"), bodyOffer()));
                received = receiveAndIntBound(pipe, ascii("HTTP/1.1 100 Continue\r\n\r\n" + SWITCH + "ready"));

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertEquals(100, ((FullHttpResponse) received.get(0)).status().code());
                assertResponseAndRaw(received, 1, "ready");
                assertEquals("abcraw", text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("abc")), DefaultHttpByteBuf.newInstance(ascii("raw"), 0))));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void serverPreservesUnfinishedRequestBodyAcrossEarly101() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta);
            List<HttpObject> received = null;

            try {
                free(receiveAndIntBound(pipe, ascii(requestHead(HttpVersion.HTTP_1_1, true))));
                String wire = text(sendAndOutBound(pipe, switching(), DefaultHttpByteBuf.newInstance(ascii("ready"), 0)));
                assertTrue(wire.startsWith("HTTP/1.1 100 Continue\r\n"), wire);
                assertTrue(wire.contains("101 Switching Protocols"), wire);

                received = receiveAndIntBound(pipe, ascii("abcraw"));

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertInstanceOf(FullHttpRequest.class, received.get(0));
                FullHttpRequest request = (FullHttpRequest) received.get(0);
                assertEquals("abc", request.content().getString(0, 3, StandardCharsets.US_ASCII));
                assertRaw(received, 1, "raw");
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void clientDoesNotSendRawBytesBeforeTheOriginalRequestEnds() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade"), bodyOffer()));
                free(receiveAndIntBound(pipe, ascii("HTTP/1.1 100 Continue\r\n\r\n" + SWITCH)));
                try {
                    free(sendAndOutBound(pipe, DefaultHttpByteBuf.newInstance(ascii("raw"), 0)));
                } catch (Exception expected) {
                    // The outbound error and channel closure are required regardless of send-future behavior.
                }

                assertFalse(pipe.channelOutboundErrors().isEmpty());
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void switchingResponseIgnoresHttpBodyFramingFields() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            List<HttpObject> received = null;

            try {
                free(sendAndOutBound(pipe, offer(HttpVersion.HTTP_1_1)));
                received = receiveAndIntBound(pipe, ascii(SWITCH.replace("\r\n\r\n", "\r\nContent-Length: 100\r\nTransfer-Encoding: chunked\r\n\r\n") + "raw"));

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertResponseAndRaw(received, 0, "raw");
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void stagedSwitchingResponseSuppressesHttpFramingAndPreservesInitialRawBytes() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta);
            try {
                free(receiveAndIntBound(pipe, ascii(requestHead(HttpVersion.HTTP_1_1, false))));
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.UPGRADE, "echo/1");
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "99");
                headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                String wire = text(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.SWITCHING_PROTOCOLS), headers(HttpHeaderNames.CONNECTION, "Upgrade"), headers, new DefaultLastHttpContent(ascii("initial")), DefaultHttpByteBuf.newInstance(ascii("raw"), 0)));
                assertTrue(wire.endsWith("\r\n\r\ninitialraw"), wire);
                assertFalse(StringUtils.lowerCase(wire, Locale.ROOT).contains("content-length"), wire);
                assertFalse(StringUtils.lowerCase(wire, Locale.ROOT).contains("transfer-encoding"), wire);
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }
}
