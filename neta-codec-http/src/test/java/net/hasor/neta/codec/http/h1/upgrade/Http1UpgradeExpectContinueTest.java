/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import java.util.List;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1UpgradeExpectContinueTest extends Http1UpgradeConformanceTestSupport {
    public Http1UpgradeExpectContinueTest(boolean oneSlot) {
        super(oneSlot);
    }

    @Test
    public void serverMustSendContinueBefore101WhenRequested() throws Throwable {
        assertServerRejects(requestHead(HttpVersion.HTTP_1_1, true), switching());
    }

    @Test
    public void clientRejects101BeforeRequestedContinue() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade"), bodyOffer()));
                free(receiveAndIntBound(pipe, ascii(SWITCH + "raw")));
                assertFalse(pipe.channelInboundErrors().isEmpty());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void clientDoesNotTreatQuotedExpectationTextAsContinue() throws Throwable {
        for (String expectation : new String[] { "extension=\"one,100-continue,two\"", "extension=\"one\\\",100-continue,two\"" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = client(neta);
                List<HttpObject> received = null;

                try {
                    FullHttpRequest request = offer(HttpVersion.HTTP_1_1);
                    request.addHeader(HttpHeaderNames.EXPECT, expectation);
                    free(sendAndOutBound(pipe, request));
                    received = receiveAndIntBound(pipe, ascii(SWITCH + "raw"));

                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertResponseAndRaw(received, 0, "raw");
                } finally {
                    free(received);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void serverDoesNotTreatQuotedExpectationTextAsContinue() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            try {
                free(receiveAndIntBound(pipe, ascii(requestHead(HttpVersion.HTTP_1_1, false).replace("\r\n\r\n", "\r\nExpect: extension=\"one,100-continue,two\"\r\n\r\n"))));
                String wire = text(sendAndOutBound(pipe, switching(), DefaultHttpByteBuf.newInstance(ascii("raw"), 0)));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                assertTrue(wire.endsWith("\r\n\r\nraw"), wire);
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void clientRecognizesContinueOutsideQuotedExtensionValues() throws Throwable {
        for (boolean continued : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = client(neta);
                List<HttpObject> received = null;

                try {
                    LastHttpHeaders headers = bodyOffer();
                    headers.setHeader(HttpHeaderNames.EXPECT, "extension=\"one\\\",100-continue,two\", 100-Continue");
                    free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade"), headers));
                    received = receiveAndIntBound(pipe, ascii((continued ? "HTTP/1.1 100 Continue\r\n\r\n" : "") + SWITCH + "raw"));
                    if (continued) {
                        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                        assertEquals(100, ((FullHttpResponse) received.get(0)).status().code());
                        assertResponseAndRaw(received, 1, "raw");
                        assertEquals("abc", text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("abc")))));
                    } else {
                        assertFalse(pipe.channelInboundErrors().isEmpty());
                        assertTrue(pipe.channel().isClose());
                    }
                } finally {
                    free(received);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void serverRecognizesContinueOutsideQuotedExtensionValues() throws Throwable {
        String request = requestHead(HttpVersion.HTTP_1_1, true).replace("Expect: 100-continue", "Expect: extension=\"one,100-continue,two\", 100-Continue");
        assertServerRejects(request, switching());
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            try {
                free(receiveAndIntBound(pipe, ascii(request)));
                String wire = text(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE), switching(), DefaultHttpByteBuf.newInstance(ascii("raw"), 0)));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                assertTrue(wire.startsWith("HTTP/1.1 100 Continue\r\n"), wire);
                assertTrue(wire.endsWith("\r\n\r\nraw"), wire);

                free(receiveAndIntBound(pipe, ascii("abc")));
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }
}
