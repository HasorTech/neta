/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.composite;
import net.hasor.neta.bytebuf.ByteBuf;

abstract class CompositeByteBufTestSupport {
    static void freeIfOwned(ByteBuf... bufs) {
        if (bufs == null) {
            return;
        }
        for (ByteBuf buf : bufs) {
            if (buf != null && buf.refCnt() > 0) {
                buf.free();
            }
        }
    }
}
