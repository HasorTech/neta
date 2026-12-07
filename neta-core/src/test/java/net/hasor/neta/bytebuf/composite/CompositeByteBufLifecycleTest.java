/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.composite;
import java.nio.ByteOrder;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CompositeByteBufLifecycleTest extends CompositeByteBufTestSupport {
    @Test
    public void test_writeByte_throws() {
        Assertions.assertThrows(Exception.class, () -> {
            CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
            try {
                composite.writeByte((byte) 1);
            } finally {
                composite.free();
            }
        });
    }

    @Test
    public void test_writeBytes_throws() {
        Assertions.assertThrows(Exception.class, () -> {
            CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
            try {
                composite.writeBytes(new byte[] { 1, 2 });
            } finally {
                composite.free();
            }
        });
    }

    @Test
    public void test_writableBytes_is_zero() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            composite.addComponent(buf);
            assert composite.writableBytes() == 0;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_free_releases_components() {
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();

        composite.addComponent(buf1.retain());
        composite.addComponent(buf2.retain());

        // Each buf has refCnt=2 (original + explicit shared retain for composite)
        assert buf1.refCnt() == 2;
        assert buf2.refCnt() == 2;

        composite.free();

        // After composite free, each buf has refCnt=1 (only original)
        assert buf1.refCnt() == 1;
        assert buf2.refCnt() == 1;
        assert composite.isFree();

        freeIfOwned(buf1, buf2);
    }

    @Test
    public void test_retain_and_release() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1 });
        composite.addComponent(buf);

        assert composite.refCnt() == 1;
        composite.retain();
        assert composite.refCnt() == 2;
        composite.release();
        assert composite.refCnt() == 1;
        assert !composite.isFree();

        composite.free();
        freeIfOwned(buf);
    }

    @Test
    public void test_discardReadBytes_removes_consumed() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            // Read all of buf1's data
            composite.readByte(); // 1
            composite.readByte(); // 2

            // Now discard the read data
            composite.discardReadBytes();

            assert composite.numComponents() == 1 : "first component should be removed";
            assert composite.readableBytes() == 2;
            assert composite.capacity() == 2;
            assert composite.readByte() == 3;
            assert composite.readByte() == 4;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_discardReadBytes_partial_component() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });

        try {
            composite.addComponent(buf1);

            composite.readByte(); // 1
            composite.readByte(); // 2

            composite.discardReadBytes();

            assert composite.numComponents() == 1;
            assert composite.readableBytes() == 2;
            assert composite.readByte() == 3;
            assert composite.readByte() == 4;
        } finally {
            composite.free();
            freeIfOwned(buf1);
        }
    }

    @Test
    public void test_discardReadBytes_no_op_when_nothing_read() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            composite.addComponent(buf);
            composite.discardReadBytes(); // should be no-op
            assert composite.readableBytes() == 3;
            assert composite.numComponents() == 1;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_discardReadBytes_releases_consumed_component() {
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();

        composite.addComponent(buf1.retain());
        composite.addComponent(buf2.retain());

        // buf1 refCnt should be 2 (original + explicit shared retain for composite)
        assert buf1.refCnt() == 2;

        // Read all of buf1
        composite.readByte();
        composite.readByte();

        // Discard should release buf1 from composite
        composite.discardReadBytes();
        assert buf1.refCnt() == 1 : "buf1 should be released from composite";
        assert buf2.refCnt() == 2 : "buf2 should still be retained";

        composite.free();
        freeIfOwned(buf1, buf2);
    }

    @Test
    public void test_isDirect_false() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            assert !composite.isDirect();
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_order_default_big_endian() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            assert composite.order() == ByteOrder.BIG_ENDIAN;
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_markReader_resetReader() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });

        try {
            composite.addComponent(buf);

            composite.readByte(); // 1
            composite.markReader();
            composite.readByte(); // 2
            composite.readByte(); // 3
            composite.resetReader();

            assert composite.readableBytes() == 3;
            assert composite.readByte() == 2;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_skipReadableBytes() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5 });

        try {
            composite.addComponent(buf);
            composite.skipReadableBytes(3);
            assert composite.readableBytes() == 2;
            assert composite.readByte() == 4;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_toString() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            composite.addComponent(buf);
            String str = composite.toString();
            assert str.contains("CompositeByteBuf");
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }
}
