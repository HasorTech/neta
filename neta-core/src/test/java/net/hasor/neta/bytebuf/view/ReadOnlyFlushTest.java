/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.view;
import java.nio.ReadOnlyBufferException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ReadOnlyFlushTest {
    @Test
    public void bug2_readOnly_flush_throwsReadOnlyException() throws Exception {
        Assertions.assertThrows(ReadOnlyBufferException.class, () -> {
            ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
            ByteBuf ro = buf.asReadOnly();

            try {
                ro.flush(); // should throw ReadOnlyBufferException
            } finally {
                ro.release();
            }
        });
    }

    @Test
    public void bug2_readOnly_flush_doesNotModifyUnderlying() throws Exception {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        // Don't call markWriter yet — writtenBytes should be 5
        int writtenBefore = buf.writtenBytes();
        ByteBuf ro = buf.asReadOnly();

        try {
            ro.flush();
            assert false : "expected ReadOnlyBufferException";
        } catch (ReadOnlyBufferException e) {
            // expected
        }
        // Verify underlying buffer state was not modified
        assert buf.writtenBytes() == writtenBefore : "underlying buffer should not be modified";
        ro.free();
    }
}
