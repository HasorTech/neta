/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "netaServer={0},tls={1},oneSlot={2},topology={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2TruncatedTlsOutputInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (String protocol : new String[] { "TLSv1.2", "TLSv1.3" }) {
                for (boolean oneSlot : new boolean[] { false, true }) {
                    for (int topology = 0; topology < 3; topology++)
                        result.add(new Object[] { server, protocol, oneSlot, topology });
                }
            }
        }

        return result;
    }

    private final boolean server;
    private final String  protocol;
    private final boolean oneSlot;
    private final int     topology;

    public Http2TruncatedTlsOutputInteropTest(boolean server, String protocol, boolean oneSlot, int topology) {
        this.server = server;
        this.protocol = protocol;
        this.oneSlot = oneSlot;
        this.topology = topology;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawPeerClosureReleasesFlowBlockedBodies() throws Exception {
        new Http2DuplexFlowTestSupport(this.server, this.protocol, this.oneSlot) {
        }.verifyTruncatedTlsOutputClose(this.topology);
    }
}
