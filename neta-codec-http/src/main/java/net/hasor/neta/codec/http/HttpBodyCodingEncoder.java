/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Opt-in compression for HTTP bodies. The caller owns content negotiation and HTTP metadata. */
public final class HttpBodyCodingEncoder implements ProtoHandler<HttpObject, HttpObject> {
    private final HttpBodyCoding coding;

    /** Uses the coding the caller has already selected for the peer. */
    public HttpBodyCodingEncoder(HttpBodyCoding coding) {
        this.coding = Objects.requireNonNull(coding, "coding");
    }

    @Override
    public void onInit(String name, int size, ProtoContext context) {
        context.context(HttpBodyCodingContext.class, new HttpBodyCodingContext(null, 0, HttpBodyCodingDecoder.DEFAULT_DECODED_CHUNK_BYTES));
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        return context.context(HttpBodyCodingContext.class).outbound.process(context, src, dst, this.coding);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        return context.context(HttpBodyCodingContext.class).outbound.event(event);
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpBodyCodingContext codingContext = context.context(HttpBodyCodingContext.class);
        if (codingContext != null) {
            codingContext.outbound.close();
        }
    }

    /** Opens a compression stream. Closing it finishes the coding and closes the destination. */
    public static DeflaterOutputStream wrap(OutputStream destination, HttpBodyCoding coding) throws IOException {
        return wrap(destination, coding, false);
    }

    static DeflaterOutputStream wrap(OutputStream destination, HttpBodyCoding coding, boolean syncFlush) throws IOException {
        return switch (coding) {
            case GZIP -> new GZIPOutputStream(destination, syncFlush);
            case DEFLATE -> new DeflaterOutputStream(destination, syncFlush);
        };
    }
}
