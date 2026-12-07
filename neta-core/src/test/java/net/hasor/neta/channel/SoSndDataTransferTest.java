/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.nio.ByteBuffer;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class SoSndDataTransferTest {
    @RegisterExtension
    public final SoSndTestResources resources = new SoSndTestResources();

    @Test
    public void test_1() {
        ByteBuf[] sndData = new ByteBuf[] {             //
                ByteBuf.wrap(new byte[] { 1, 2, 3, 4 }),//
                ByteBuf.wrap(new byte[] { 1 }),         //
                ByteBuf.EMPTY,                          //
                ByteBuf.wrap(new byte[] { 1, 2, 3 })    //
        };
        ByteBuffer wrap = ByteBuffer.wrap(new byte[1]);

        SoSndData soData = this.resources.create(8, sndData);
        assert soData.getDataSize() == 8;
        assert soData.hasReadable();

        soData.transferTo(wrap);
        assert soData.getDataSize() == 8;
        assert soData.hasReadable();

        soData.transferTo(wrap);
        assert soData.getDataSize() == 8;
        assert soData.hasReadable();
        soData.failed(new SoUnfinishedSndException("test ends with partially consumed output"));
    }

    @Test
    public void test_2() {
        ByteBuf[] sndData = new ByteBuf[] {             //
                ByteBuf.wrap(new byte[] { 1, 2, 3, 4 }),//
                ByteBuf.wrap(new byte[] { 1 }),         //
                ByteBuf.EMPTY,                          //
                ByteBuf.wrap(new byte[] { 1, 2, 3 })    //
        };
        ByteBuffer wrap = ByteBuffer.wrap(new byte[1]);

        SoSndData soData = this.resources.create(8, sndData);
        assert soData.getDataSize() == 8;
        assert soData.hasReadable();

        long testReadableBytes = soData.getDataSize();
        while (testReadableBytes > 0) {
            assert soData.getDataSize() == 8;
            assert soData.hasReadable();
            soData.transferTo(wrap);
            wrap.clear();
            testReadableBytes--;
        }

        assert soData.getDataSize() == 8;
        assert !soData.hasReadable();
        soData.completed();
    }

    @Test
    public void test_3() {
        ByteBuf[] sndData = new ByteBuf[] {             //
                ByteBuf.wrap(new byte[] { 1, 2, 3, 4 }),//
                ByteBuf.wrap(new byte[] { 1 }),         //
                ByteBuf.EMPTY,                          //
                ByteBuf.wrap(new byte[] { 1, 2, 3 })    //
        };
        ByteBuffer wrap = ByteBuffer.wrap(new byte[3]);

        SoSndData soData = this.resources.create(8, sndData);

        assert soData.transferTo(wrap) == 3;
        assert wrap.get(0) == 1;
        assert wrap.get(1) == 2;
        assert wrap.get(2) == 3;
        wrap.clear();

        assert soData.transferTo(wrap) == 3;
        assert wrap.get(0) == 4;
        assert wrap.get(1) == 1;
        assert wrap.get(2) == 1;
        wrap.clear();

        assert soData.transferTo(wrap) == 2;
        assert wrap.get(0) == 2;
        assert wrap.get(1) == 3;
        wrap.clear();

        assert soData.getDataSize() == 8;
        assert !soData.hasReadable();
        soData.completed();
    }
}
