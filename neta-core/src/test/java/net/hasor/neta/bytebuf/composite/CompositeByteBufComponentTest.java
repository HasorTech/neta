/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.composite;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CompositeByteBufComponentTest extends CompositeByteBufTestSupport {
    @Test
    public void test_compositeBuffer_empty() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            assert composite != null;
            assert composite.numComponents() == 0;
            assert composite.readableBytes() == 0;
            assert composite.capacity() == 0;
            assert !composite.isFree();
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_compositeBuffer_with_allocator() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer(ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR);
        try {
            assert composite != null;
            assert composite.alloc() == ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_compositeBuffer_with_buffers() {
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 4, 5, 6 });
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer(buf1, buf2);

        try {
            assert composite.numComponents() == 2;
            assert composite.readableBytes() == 6;
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_addComponent_single() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 10, 20, 30 });

        try {
            composite.addComponent(buf);
            assert composite.numComponents() == 1;
            assert composite.readableBytes() == 3;
            assert composite.capacity() == 3;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_addComponent_multiple() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4, 5 });
        ByteBuf buf3 = ByteBuf.wrap(new byte[] { 6 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);
            composite.addComponent(buf3);
            assert composite.numComponents() == 3;
            assert composite.readableBytes() == 6;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
            freeIfOwned(buf3);
        }
    }

    @Test
    public void test_addComponent_null_ignored() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            composite.addComponent(null);
            assert composite.numComponents() == 0;
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_addComponent_empty_buf_ignored() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            composite.addComponent(ByteBuf.EMPTY);
            assert composite.numComponents() == 0;
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_addComponent_transfers_ownership() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        int refCntBefore = buf.refCnt();
        boolean transferred = false;

        try {
            composite.addComponent(buf);
            transferred = true;
            assert buf.refCnt() == refCntBefore : "addComponent should not retain the buffer";
        } finally {
            composite.free();
            if (!transferred) {
                freeIfOwned(buf);
            }
        }
        assert buf.refCnt() == 0 : "component should be released by the composite";
    }

    @Test
    public void test_addComponent_accepts_empty_and_releases_it() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[0]);

        try {
            composite.addComponent(buf);
            assert composite.numComponents() == 0;
        } finally {
            composite.free();
        }
        assert buf.refCnt() == 0 : "empty component ownership should still be consumed";
    }

    @Test
    public void test_addComponent_chaining() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 2 });

        try {
            CompositeByteBuf result = composite.addComponent(buf1).addComponent(buf2);
            assert result == composite;
            assert composite.numComponents() == 2;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_addComponents_varargs() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 2 });
        ByteBuf buf3 = ByteBuf.wrap(new byte[] { 3 });

        try {
            composite.addComponents(buf1, buf2, buf3);
            assert composite.numComponents() == 3;
            assert composite.readableBytes() == 3;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
            freeIfOwned(buf3);
        }
    }

    @Test
    public void test_addComponent_after_partial_read() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });

        try {
            composite.addComponent(buf1);
            composite.readByte(); // read 1

            // Dynamically append more data
            composite.addComponent(buf2);

            assert composite.readableBytes() == 3;
            assert composite.readByte() == 2;
            assert composite.readByte() == 3;
            assert composite.readByte() == 4;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_addComponent_after_discard() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });
        ByteBuf buf3 = ByteBuf.wrap(new byte[] { 5, 6 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            // Read and discard buf1
            composite.readByte();
            composite.readByte();
            composite.discardReadBytes();

            // Append new data
            composite.addComponent(buf3);

            assert composite.readableBytes() == 4;
            assert composite.readByte() == 3;
            assert composite.readByte() == 4;
            assert composite.readByte() == 5;
            assert composite.readByte() == 6;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
            freeIfOwned(buf3);
        }
    }

    @Test
    public void test_decompose() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 2 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            List<ByteBuf> components = composite.decompose();
            assert components.size() == 2;
            assert components.get(0) == buf1;
            assert components.get(1) == buf2;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_decompose_unmodifiable() {
        Assertions.assertThrows(UnsupportedOperationException.class, () -> {
            CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
            ByteBuf buf = ByteBuf.wrap(new byte[] { 1 });

            try {
                composite.addComponent(buf);
                List<ByteBuf> components = composite.decompose();
                components.add(buf);
            } finally {
                composite.free();
                freeIfOwned(buf);
            }
        });
    }

    @Test
    public void test_large_number_of_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf[] bufs = new ByteBuf[100];

        try {
            for (int i = 0; i < 100; i++) {
                bufs[i] = ByteBuf.wrap(new byte[] { (byte) i });
                composite.addComponent(bufs[i]);
            }

            assert composite.numComponents() == 100;
            assert composite.readableBytes() == 100;

            for (int i = 0; i < 100; i++) {
                assert composite.readByte() == (byte) i;
            }
        } finally {
            composite.free();
            for (ByteBuf b : bufs) {
                if (b != null) {
                    freeIfOwned(b);
                }
            }
        }
    }

    @Test
    public void test_addComponent_partially_read_source() {
        ByteBuf buf = ByteBuf.wrap(new byte[] { 10, 20, 30, 40, 50 });
        buf.readByte(); // skip first byte, readableBytes=4
        buf.readByte(); // skip second byte, readableBytes=3

        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            composite.addComponent(buf);
            assert composite.readableBytes() == 3;
            assert composite.readByte() == 30;
            assert composite.readByte() == 40;
            assert composite.readByte() == 50;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }
}
