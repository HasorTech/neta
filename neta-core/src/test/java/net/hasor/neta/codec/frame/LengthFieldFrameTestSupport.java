/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.util.Objects;
import java.util.Queue;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;

abstract class LengthFieldFrameTestSupport {
    static void closeTransport(NetManager neta, VrtTransfer transfer) throws java.io.IOException {
        if (transfer != null) {
            transfer.close();
        }
        if (neta != null) {
            neta.shutdown();
        }
    }

    static void assertNextFrame(Queue<ByteBuf> rcvData, int readableBytes, byte[] expected) {
        ByteBuf buf = rcvData.poll();
        if (buf == null) {
            throw new AssertionError("expected frame but queue is empty");
        }

        try {
            assert buf.readableBytes() == readableBytes;
            assert Objects.deepEquals(buf.asByteArray(), expected);
        } finally {
            buf.free();
        }
    }

    final void coderTest1_case1(Queue<ByteBuf> rcvData) {
        assertNextFrame(rcvData, 6, new byte[] { 0, 4, 1, 2, 3, 4 });
        assertNextFrame(rcvData, 4, new byte[] { 0, 2, 1, 2 });
        assertNextFrame(rcvData, 10, new byte[] { 0, 8, 1, 2, 3, 4, 5, 6, 7, 8 });
        assertNextFrame(rcvData, 2, new byte[] { 0, 0 });
        assertNextFrame(rcvData, 3, new byte[] { 0, 1, 1 });
    }

    final void coderTest1_case2(Queue<ByteBuf> rcvData) {
        assertNextFrame(rcvData, 4, new byte[] { 1, 2, 3, 4 });
        assertNextFrame(rcvData, 2, new byte[] { 1, 2 });
        assertNextFrame(rcvData, 8, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
        assertNextFrame(rcvData, 0, new byte[0]);
        assertNextFrame(rcvData, 1, new byte[] { 1 });
    }

    // LITTLE_ENDIAN byte order

    // Different length field sizes

    // lengthAdjustment parameter

    // frameMaxSize exceeded

    // Negative frame length

    // Constructor validation

    // Zero-length body

    // Decoder direction tests
}
