/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.view;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ReadOnlyByteOrderTest {
    @Test
    public void readOnly_order_withArg_throws() {
        Assertions.assertThrows(ReadOnlyBufferException.class, () -> {
            ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });
            ByteBuf ro = buf.asReadOnly();

            try {
                ro.order(ByteOrder.LITTLE_ENDIAN); // should throw
            } finally {
                ro.release();
            }
        });
    }

    @Test
    public void readOnly_order_noArg_allowed() {
        // Reading current byte order should work
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        ByteBuf ro = buf.asReadOnly();
        assert ro.order() == ByteOrder.LITTLE_ENDIAN : "read-only should report underlying order";
        ro.free();
    }

    @Test
    public void readOnly_order_doesNotModifyUnderlying() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        assert buf.order() == ByteOrder.BIG_ENDIAN;
        ByteBuf ro = buf.asReadOnly();

        try {
            ro.order(ByteOrder.LITTLE_ENDIAN);
            assert false : "should throw ReadOnlyBufferException";
        } catch (ReadOnlyBufferException e) {
            // expected
        }

        // Verify underlying buffer was NOT modified
        assert buf.order() == ByteOrder.BIG_ENDIAN : "underlying buffer order should not be modified";
        ro.free();
    }
}
