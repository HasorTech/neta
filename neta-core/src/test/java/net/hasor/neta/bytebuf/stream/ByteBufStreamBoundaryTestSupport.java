/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.stream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import net.hasor.neta.bytebuf.ByteBufTestResources;

abstract class ByteBufStreamBoundaryTestSupport {
    @org.junit.jupiter.api.extension.RegisterExtension
    public final ByteBufTestResources resources = new ByteBufTestResources();

    final ByteBufInputStream emptyInput() {
        ByteBuf buf = resources.own(ByteBufAllocator.DEFAULT.heapBuffer(0, 0));
        buf.markWriter();
        return new ByteBufInputStream(buf);
    }

    final ByteBufInputStream inputWithBytes(int count) {
        ByteBuf buf = resources.own(ByteBufAllocator.DEFAULT.heapBuffer(count));
        for (int i = 0; i < count; i++) {
            buf.writeByte((byte) i);
        }
        buf.markWriter();
        return new ByteBufInputStream(buf);
    }
}
