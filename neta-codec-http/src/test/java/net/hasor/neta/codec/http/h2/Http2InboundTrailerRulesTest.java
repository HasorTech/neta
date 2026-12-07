/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.cobble.StringUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "server={0}, fragmented={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2InboundTrailerRulesTest extends Http2MessageSemanticsTestSupport {
    public Http2InboundTrailerRulesTest(boolean server, boolean fragmented) {
        super(server, fragmented);
    }

    @Test
    public void trailerRequiresEndStreamAndForbidsPseudoFields() throws Throwable {
        for (String[] fields : new String[][] { { "x-end", "yes" }, { this.server ? ":path" : ":status", this.server ? "/" : "200" }, { "content-length", "0" } }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                HpackEncoder encoder = new HpackEncoder(4096);

                try {
                    free(receiveAndIntBound(pipe, frames(encoder, 1, false, initial())));
                    free(receiveAndOutBound(pipe, frames(encoder, 1, !StringUtils.equals("x-end", fields[0]), fields)));
                    assertResetEvent(pipe, 1);
                    free(drainQueue(pipe.channelInbound()));
                    assertHealthyNextStream(pipe, encoder, 3);
                } finally {
                    close(pipe);
                }
            });
        }
    }
}
