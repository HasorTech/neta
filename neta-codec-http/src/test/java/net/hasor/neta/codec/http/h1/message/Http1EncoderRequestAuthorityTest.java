/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "version={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderRequestAuthorityTest extends Http1RequestSemanticsTestSupport {
    public Http1EncoderRequestAuthorityTest(HttpVersion version, boolean oneSlot) {
        super(version, oneSlot);
    }

    @Test
    public void hostPresenceIsCheckedAtTheEndOfFullAndStagedHeaders() throws Throwable {
        for (boolean full : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                HttpObject message;
                if (full) {
                    message = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/");
                } else {
                    accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.GET, "/"));
                    message = new DefaultLastHttpHeaders();
                }
                if (this.version == HttpVersion.HTTP_1_1) {
                    rejected(pipe, message);
                } else {
                    assertTrue(accepted(pipe, message).endsWith("\r\n"));
                    if (!full) {
                        accepted(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY));
                    }
                }
            });
        }
    }

    @Test
    public void duplicateHostFieldsCannotBeSentEvenWhenIdentical() throws Throwable {
        for (boolean full : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                if (full) {
                    DefaultFullHttpRequest request = request(HttpMethod.GET, ByteBuf.EMPTY);
                    request.addHeader("hOsT", "example.test");
                    rejected(pipe, request);
                } else {
                    accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.GET, "/"));
                    accepted(pipe, new DefaultHttpHeaders().addHeader("Host", "example.test"));
                    rejected(pipe, new DefaultLastHttpHeaders().addHeader("hOsT", "example.test"));
                }
            });
        }
    }

    @Test
    public void separateVersionInstancesCannotBypassRequiredHost() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            HttpVersion separate = new HttpVersion("HTTP", 1, this.version.minorVersion(), this.version == HttpVersion.HTTP_1_1);
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(separate, HttpMethod.GET, "/");
            if (this.version == HttpVersion.HTTP_1_1) {
                rejected(pipe, request);
            } else {
                accepted(pipe, request);
            }
        });
    }

    @Test
    public void malformedHostIsRejectedBeforePublishingItsHeaderBlock() throws Throwable {
        for (String host : new String[] { "user@example.test", "a/b", "a b", "host:abc", "[:::]", "::1", "[::1]suffix", "a%xy" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/");
                request.addHeader("Host", host);
                rejected(pipe, request);
            });
        }
    }

    @Test
    public void validHostValuesKeepTheirOriginalOctets() throws Throwable {
        for (String host : new String[] { "", "example.test", "\tEXAMPLE.test:080 \t", "[::1]:8080", "[v1.a:b]", "%41.example", "host:", "host:65536" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/");
                request.addHeader("Host", host);
                assertTrue(accepted(pipe, request).contains("Host: " + host + "\r\n"));
            });
        }
    }

    @Test
    public void hostTrackingDoesNotLeakToTheNextMessage() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            accepted(pipe, request(HttpMethod.GET, ByteBuf.EMPTY));
            DefaultFullHttpRequest next = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/next");
            if (this.version == HttpVersion.HTTP_1_1) {
                rejected(pipe, next);
            } else {
                accepted(pipe, next);
            }
        });
    }

    @Test
    public void absoluteTargetRequiresMatchingHostAcrossFullAndStagedHeaders() throws Throwable {
        for (boolean full : new boolean[] { false, true }) {
            for (String[] pair : new String[][] { { "http://actual.test:8080/path", "other.test:8080" }, { "http://actual.test:8080/path", "actual.test" }, { "urn:example:document", "unexpected.test" } }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    if (full) {
                        DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, pair[0]);
                        request.addHeader("Host", pair[1]);
                        rejected(pipe, request);
                    } else {
                        accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.GET, pair[0]));
                        rejected(pipe, new DefaultLastHttpHeaders().addHeader("Host", pair[1]));
                    }
                });
            }
        }
    }

    @Test
    public void absoluteAuthorityPreservesSpellingAndExcludesUserInfo() throws Throwable {
        for (boolean full : new boolean[] { false, true }) {
            for (String[] pair : new String[][] { { "http://EXAMPLE.test:080/a%2Fb?q=%2f", "EXAMPLE.test:080" }, { "https://[2001:db8::1]:443/", "[2001:db8::1]:443" }, { "http://[v1.a:b]:80/", "[v1.a:b]:80" }, { "http://%41.example/path", "%41.example" }, { "ftp://user:pass@host:21/a@b?next=@other", "host:21" }, { "urn:example:document", "" }, { "foo:/path?query", "" }, { "foo://host:/path", "host:" } }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    String value = "\t" + pair[1] + " \t";
                    String wire;
                    if (full) {
                        DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, pair[0]);
                        request.addHeader("Host", value);
                        wire = accepted(pipe, request);
                    } else {
                        wire = accepted(pipe, new DefaultHttpRequest(this.version, HttpMethod.GET, pair[0]));
                        wire += accepted(pipe, new DefaultLastHttpHeaders().addHeader("Host", value));
                        wire += accepted(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY));
                    }

                    assertTrue(wire.startsWith("GET " + pair[0] + " " + this.version + "\r\n"), wire);
                    assertTrue(wire.contains("Host: " + value + "\r\n"), wire);
                });
            }
        }
    }

    @Test
    public void connectDefaultPortAndOriginPathsDoNotRequireTargetHostEquality() throws Throwable {
        for (String[] pair : new String[][] { { "CONNECT", "example.test:80" }, { "GET", "//not-an-authority/path" }, { "GET", "/path?next=http://other.test/" }, { "OPTIONS", "*" } }) {
            autoCloseNeta(neta -> {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.valueOf(pair[0]), pair[1]);
                request.addHeader("Host", "example.test");
                assertTrue(accepted(open(neta), request).startsWith(pair[0] + " " + pair[1] + " "));
            });
        }
    }

    @Test
    public void targetAuthorityDoesNotLeakToFollowingRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            for (String[] pair : new String[][] { { "http://first.test/a", "first.test" }, { "/b", "second.test" }, { "urn:example:document", "" }, { "http://last.test/c", "last.test" } }) {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, pair[0]);
                request.addHeader("Host", pair[1]);
                request.addHeader("Connection", "keep-alive");
                assertTrue(accepted(pipe, request).startsWith("GET " + pair[0] + " "));
            }
        });
    }
}
