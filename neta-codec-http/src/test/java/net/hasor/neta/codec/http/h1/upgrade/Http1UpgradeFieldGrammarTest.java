/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.FullHttpResponse;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1UpgradeFieldGrammarTest extends Http1UpgradeConformanceTestSupport {
    public Http1UpgradeFieldGrammarTest(boolean oneSlot) {
        super(oneSlot);
    }

    @Test
    public void requestSenderRejectsEmptyUpgradeListMembers() throws Throwable {
        for (String protocol : new String[] { ",echo/1", "echo/1,", "echo/1, , unused/2", "," }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = client(neta);
                try {
                    FullHttpRequest request = offer(HttpVersion.HTTP_1_1);
                    request.setHeader(HttpHeaderNames.UPGRADE, protocol);
                    try {
                        free(sendAndOutBound(pipe, request));
                    } catch (Exception expected) {
                        // The error must also reach the ordinary outbound pipeline.
                    }

                    assertFalse(pipe.channelOutboundErrors().isEmpty(), "sent an empty Upgrade list member: " + protocol);
                    assertTrue(pipe.channel().isClose());
                } finally {
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void responseSenderRejectsEmptyUpgradeListMembers() throws Throwable {
        for (String protocol : new String[] { ",echo/1", "echo/1,", "echo/1, , echo/1", "," }) {
            FullHttpResponse response = switching();
            response.setHeader(HttpHeaderNames.UPGRADE, protocol);
            assertServerRejects(requestHead(HttpVersion.HTTP_1_1, false), response);
        }
    }

    @Test
    public void anEmptyUpgradeFieldCannotBeCombinedWithAnotherOutboundField() throws Throwable {
        for (boolean first : new boolean[] { false, true }) {
            FullHttpResponse response = switching();
            response.setHeader(HttpHeaderNames.UPGRADE, first ? "" : "echo/1");
            response.addHeader(HttpHeaderNames.UPGRADE, first ? "echo/1" : "");
            assertServerRejects(requestHead(HttpVersion.HTTP_1_1, false), response);
        }
    }
}
