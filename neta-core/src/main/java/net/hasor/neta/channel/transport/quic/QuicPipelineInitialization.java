/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.neta.channel.ProtoBuildContext;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.codec.ssl.SslContext;

/** Captures the root context constructed by NetChannel until the QUIC channel fields are initialized. */
final class QuicPipelineInitialization implements ProtoInitializer {
    private ProtoBuildContext context;

    @Override
    public void config(ProtoBuildContext context) {
        this.context = context;
    }

    void configure(ProtoInitializer initializer, SslContext sslContext) {
        if (sslContext != null) {
            this.context.context(SslContext.class, sslContext);
        }
        initializer.config(this.context);
    }
}
