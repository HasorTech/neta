/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.time.Instant;
import java.util.Objects;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpDate;

/** Origin-response metadata, installed per HTTP/1 connection or HTTP/2 stream. */
final class ResponseDateEncoder implements ProtoHandler<Object, Object> {
    private static volatile CachedDate cached;
    private                 int        pendingStatus;
    private                 boolean    normalizeDate;
    private                 boolean    dateSeen;

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            Object message = src.peekMessage();
            if (message instanceof HttpResponse response) {
                HttpVersion version = response.protocolVersion();
                this.normalizeDate = version == HttpVersion.HTTP_1_0 || version == HttpVersion.HTTP_1_1 || version == HttpVersion.HTTP_2_0;
                int status = response.status().code();
                this.pendingStatus = status >= 200 || this.normalizeDate ? status : 0;
                this.dateSeen = false;
            }

            if (this.pendingStatus != 0 && message instanceof HttpHeaders headers && !(message instanceof TrailerHttpHeaders)) {
                if (!this.dateSeen && headers.containsHeader(HttpHeaderNames.DATE)) {
                    this.dateSeen = true;
                    if (this.normalizeDate) {
                        HttpHeaderUtils.normalizeDateHeader(headers, ResponseDateEncoder::currentDate);
                    }
                }
                if (message instanceof LastHttpHeaders) {
                    if (this.pendingStatus >= 200 && !this.dateSeen) {
                        headers.addHeader(HttpHeaderNames.DATE, currentDate());
                    }
                    this.pendingStatus = 0;
                }
            }

            dst.offerMessage(src.takeMessage());
        }
        return ProtoStatus.Next;
    }

    static String currentDate() {
        long seconds = Math.floorDiv(System.currentTimeMillis(), 1000);
        CachedDate value = cached;
        if (value == null || value.seconds != seconds) {
            value = new CachedDate(seconds, HttpDate.from(Instant.ofEpochSecond(seconds)).formatImfFixdate());
            cached = value;
        }
        return value.text;
    }

    private record CachedDate(long seconds, String text) {

        @Override
            public boolean equals(Object obj) {
                return obj instanceof CachedDate other && this.seconds == other.seconds && Objects.equals(this.text, other.text);
            }

            @Override
            public int hashCode() {
                int hash = Long.hashCode(this.seconds);
                hash = 31 * hash + Objects.hashCode(this.text);
                return hash;
            }

            @Override
            public String toString() {
                return "CachedDate[seconds=" + this.seconds + ", text=" + this.text + "]";
            }
        }
}
