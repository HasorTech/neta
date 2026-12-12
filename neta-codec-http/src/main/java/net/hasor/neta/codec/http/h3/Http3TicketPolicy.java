/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Optional;
import java.util.TreeMap;
import net.hasor.neta.channel.transport.quic.QuicTicketContext;
import net.hasor.neta.channel.transport.quic.QuicTicketDecision;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;

/** Accepts h3 early data when the server still advertises the captured SETTINGS. */
public final class Http3TicketPolicy implements QuicTicketPolicy {
    private final byte[] snapshot;

    public Http3TicketPolicy(Http3Settings settings) {
        var values = new TreeMap<>(settings.advertisedValues());
        ByteBuffer bytes = ByteBuffer.allocate(values.size() * 2 * Long.BYTES);
        values.forEach((id, value) -> bytes.putLong(id).putLong(value));
        this.snapshot = bytes.array();
    }

    private boolean isHttp3(QuicTicketContext context) {
        return context.tls() != null && "h3".equals(context.tls().applicationProtocol());
    }

    @Override
    public QuicTicketDecision decideTicket(QuicTicketContext context) {
        return isHttp3(context) ? QuicTicketDecision.allow(this.snapshot) : QuicTicketDecision.REJECT;
    }

    @Override
    public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot) {
        return isHttp3(context) && savedSnapshot.filter(saved -> Arrays.equals(this.snapshot, saved)).isPresent();
    }
}
