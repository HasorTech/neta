/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.Objects;

public final class ProtoContextCapture {
    private volatile ProtoBuildContext context;

    public void capture(ProtoBuildContext context) {
        this.context = context;
    }

    public ProtoInitializer wrap(ProtoInitializer initializer) {
        return context -> {
            this.capture(context);
            initializer.config(context);
        };
    }

    public ProtoBuildContext context() {
        return Objects.requireNonNull(this.context, "pipeline has not been initialized");
    }

    ProtoContextService service() {
        return (ProtoContextService) this.context();
    }
}
