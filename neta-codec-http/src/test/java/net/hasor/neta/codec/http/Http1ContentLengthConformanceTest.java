/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}, version={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ContentLengthConformanceTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { true, "HTTP/1.0" }, { true, "HTTP/1.1" }, { false, "HTTP/1.0" }, { false, "HTTP/1.1" } });
    }

    private final boolean request;
    private final String  version;

    public Http1ContentLengthConformanceTest(boolean request, String version) {
        this.request = request;
        this.version = version;
    }

    @Test
    public void unsignedDecimalAndOptionalWhitespaceSurviveEverySplit() throws Throwable {
        for (String value : new String[] { "0", "000", "3", "\t0003 \t" }) {
            String body = value.indexOf('3') >= 0 ? "abc" : "";
            verifyEverySplit("Content-Length: " + value + "\r\n", body, false);
        }
    }

    @Test
    public void invalidDecimalValuesAreRejectedBeforeBodyCompletion() throws Throwable {
        for (String value : new String[] { "", "\t", "+0", "-0", "-1", "1 0", "0x0", "1.0", "9223372036854775808", "18446744073709551616", "\u000b0", "0\u000c" }) {
            verifyEverySplit("Content-Length: " + value + "\r\n", "", true);
        }
    }

    @Test
    public void repeatedAndListLengthsUseTheStrictRejectionPolicy() throws Throwable {
        for (String fields : new String[] { "Content-Length: 0\r\nContent-Length: 1\r\n", "Content-Length: 1\r\ncontent-length: 0\r\n", "Content-Length: 0\r\nContent-Length: 0\r\n", "Content-Length: 0, 0\r\n", "Content-Length: 0, 1\r\n" }) {
            verifyEverySplit(fields, "", true);
        }
    }

    @Test
    public void maximumLengthDoesNotOverflowOrPrematurelyComplete() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            List<HttpObject> out = receiveAndIntBound(pipe, ascii(initialLine() + "Host: example.test\r\nContent-Length: 9223372036854775807\r\n\r\na"));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertFalse(out.stream().anyMatch(LastHttpContent.class::isInstance));
                HttpContextImpl state = pipe.channel().findProtoContext(HttpContextImpl.class);
                assertEquals(Long.MAX_VALUE, (this.request ? state.req : state.resp).contentLength);
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void invalidLengthDoesNotAllowAnotherMessageOnTheConnection() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            List<HttpObject> first = receiveAndIntBound(pipe, ascii(initialLine() + "Host: example.test\r\nContent-Length: invalid\r\n\r\n"));

            try {
                assertFalse(pipe.channelInboundErrors().isEmpty());
                if (!pipe.channel().isClose()) {
                    List<HttpObject> next = receiveAndIntBound(pipe, ascii(initialLine() + "Host: example.test\r\nContent-Length: 0\r\n\r\n"));
                    try {
                        HttpContextImpl state = pipe.channel().findProtoContext(HttpContextImpl.class);
                        assertTrue((this.request ? state.req : state.resp).failed, "decoder must remain failed");
                        assertTrue(next.isEmpty(), "invalid framing is not recoverable on the same connection: " + next);
                    } finally {
                        free(next);
                    }
                }
            } finally {
                free(first);
                pipe.channel().closeNow();
            }
        });
    }

    private void verifyEverySplit(String fields, String body, boolean invalid) throws Throwable {
        String wire = initialLine() + "Host: example.test\r\n" + fields + "\r\n" + body;
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = open(neta);
                List<HttpObject> out = new ArrayList<>();

                try {
                    out.addAll(receiveAndIntBound(pipe, ascii(wire.substring(0, split))));
                    if (split < wire.length() && pipe.channelInboundErrors().isEmpty()) {
                        out.addAll(receiveAndIntBound(pipe, ascii(wire.substring(split))));
                    }
                    String description = fields + " at split " + split;
                    if (invalid) {
                        assertFalse(pipe.channelInboundErrors().isEmpty(), description);
                        assertInstanceOf(HttpBadRequestException.class, pipe.channelInboundErrors().peek(), description);
                        assertFalse(out.stream().anyMatch(LastHttpContent.class::isInstance), description);
                    } else {
                        assertTrue(pipe.channelInboundErrors().isEmpty(), description);

                        StringBuilder decoded = new StringBuilder();
                        int endings = 0;

                        for (HttpObject object : out) {
                            if (object instanceof HttpContent content) {
                                decoded.append(content.content().getString(0, content.content().readableBytes(), StandardCharsets.US_ASCII));
                            }
                            if (object instanceof LastHttpContent) {
                                endings++;
                            }
                        }

                        assertEquals(body, decoded.toString(), description);
                        assertEquals(1, endings, description);
                    }
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private VirtualPipe open(NetManager neta) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            if (this.request) {
                ctx.addLastDecoder("decoder", new HttpRequestDecoder());
            } else {
                ctx.addLastDecoder("decoder", new HttpResponseDecoder());
            }
        }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private String initialLine() {
        return this.request ? "POST /length " + this.version + "\r\n" : this.version + " 200 OK\r\n";
    }
}
