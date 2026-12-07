/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;

/** Position of a child buffer within a composite or queue-backed view. */
final class ByteBufComponent {
    final ByteBuf buf;
    final byte[]  cachedArray;
    int cachedArrayBase;
    int compositeOffset;
    int length;

    ByteBufComponent(ByteBuf buf, int compositeOffset, int length) {
        this.buf = buf;
        this.compositeOffset = compositeOffset;
        this.length = length;

        this.cachedArray = this.currentArray();
        if (this.cachedArray != null) {
            this.cachedArrayBase = buf.readerIndex();
        }
    }

    // Queue searches use the backing storage visible at the time of the search.
    byte[] currentArray() {
        if (this.buf instanceof WrapArrayBuffer) {
            return ((WrapArrayBuffer) this.buf).backingArray();
        }
        if (this.buf instanceof AutoArrayByteBuf) {
            return ((AutoArrayByteBuf) this.buf).target;
        }

        return null;
    }
}
