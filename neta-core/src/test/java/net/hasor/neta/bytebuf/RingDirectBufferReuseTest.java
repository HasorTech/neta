/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import org.junit.jupiter.api.Test;

public class RingDirectBufferReuseTest {
    @Test
    public void ringDirect_free_and_reallocate() {
        // Verify that ring direct buffer can be freed and reallocated
        // multiple times without issues (exercises the _free path)
        for (int i = 0; i < 10; i++) {
            ByteBuf buf = ByteBufAllocator.DEFAULT.ringDirectBuffer(64);
            buf.writeBytes(new byte[] { 1, 2, 3, 4 });
            buf.markWriter();
            assert buf.readByte() == 1;
            buf.free();
            assert buf.isFree();
        }
    }

    @Test
    public void ringDirect_small_buffer_free() {
        // Small ring direct buffer — should try SmallBufferCache path
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringDirectBuffer(32);
        buf.writeBytes(new byte[] { (byte) 0xAA, (byte) 0xBB });
        buf.markWriter();
        assert buf.readByte() == (byte) 0xAA;
        buf.free();
        assert buf.isFree();
    }
}
