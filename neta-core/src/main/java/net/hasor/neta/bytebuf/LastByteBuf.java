/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;

/** Final chunk sharing its content's storage, indices and reference count. */
final class LastByteBuf extends ByteBufProxy {
    LastByteBuf(ByteBuf content) {
        super(content);
    }

    @Override
    public boolean isLast() {
        return true;
    }
}
