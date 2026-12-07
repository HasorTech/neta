/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.composite;
import java.nio.ByteBuffer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import org.junit.jupiter.api.Test;

public class CompositeReleasedAccessTest {
    @Test
    public void bug3_composite_getByte_afterFree_throwsISE() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        composite.addComponent(buf);

        // Verify works before free
        assert composite.getByte(0) == 1;

        composite.free();
        try {
            composite.getByte(0);
            assert false : "expected IllegalStateException after free";
        } catch (IllegalStateException e) {
            assert StringUtils.equals(e.getMessage(), "has been released.") : "wrong message: " + e.getMessage();
        }
    }

    @Test
    public void bug3_composite_getBytes_byteArray_afterFree_throwsISE() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        composite.addComponent(buf);

        composite.free();
        try {
            byte[] dst = new byte[3];
            composite.getBytes(0, dst);
            assert false : "expected IllegalStateException after free";
        } catch (IllegalStateException e) {
            assert StringUtils.equals(e.getMessage(), "has been released.") : "wrong message: " + e.getMessage();
        }
    }

    @Test
    public void bug3_composite_getBytes_ByteBuffer_afterFree_throwsISE() throws Exception {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        composite.addComponent(buf);

        composite.free();
        try {
            ByteBuffer dst = ByteBuffer.allocate(3);
            composite.getBuffer(0, dst, 3);
            assert false : "expected IllegalStateException after free";
        } catch (IllegalStateException e) {
            assert StringUtils.equals(e.getMessage(), "has been released.") : "wrong message: " + e.getMessage();
        }
    }

    @Test
    public void bug3_composite_getBytes_ByteBuf_afterFree_throwsISE() throws Exception {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        composite.addComponent(buf1);

        composite.free();
        ByteBuf dst = ByteBufAllocator.DEFAULT.heapBuffer(3);
        try {
            composite.getBuffer(0, dst, 3);
            assert false : "expected IllegalStateException after free";
        } catch (IllegalStateException e) {
            assert StringUtils.equals(e.getMessage(), "has been released.") : "wrong message: " + e.getMessage();
        } finally {
            dst.free();
        }
    }

    @Test
    public void bug3_composite_readByte_afterFree_throwsISE() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        composite.addComponent(buf);

        composite.free();
        try {
            composite.readByte();
            assert false : "expected IllegalStateException or IndexOutOfBoundsException after free";
        } catch (IllegalStateException | IndexOutOfBoundsException e) {
            // After free, indices are still set but components cleared.
            // The read path hits checkFree via _getByte.
        }
    }

    @Test
    public void bug5_composite_readAfterFreeAndReuse_cacheClear() {
        // This test verifies that the component cache index is properly reset
        // by exercising sequential reads across components, freeing, and checking
        // that state is clean. The main validation is that no stale index causes
        // an incorrect component lookup.
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 0x01, 0x02 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 0x03, 0x04 });
        ByteBuf buf3 = ByteBuf.wrap(new byte[] { 0x05, 0x06 });
        composite.addComponent(buf1);
        composite.addComponent(buf2);
        composite.addComponent(buf3);

        // Read sequentially to advance lastAccessedComponentIndex to component 2
        assert composite.readByte() == 0x01;
        assert composite.readByte() == 0x02;
        assert composite.readByte() == 0x03;
        assert composite.readByte() == 0x04;
        assert composite.readByte() == 0x05;
        // lastAccessedComponentIndex should now point to component 2

        composite.free();

        // After free, getByte should throw ISE (not ArrayIndexOutOfBoundsException
        // from stale cache index on empty component list)
        try {
            composite.getByte(0);
            assert false : "expected ISE after free";
        } catch (IllegalStateException e) {
            assert StringUtils.equals(e.getMessage(), "has been released.");
        }
    }
}
