/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;
import net.hasor.neta.codec.LengthFieldBasedFrameHandler;
import org.junit.jupiter.api.Test;

public class LengthFieldFrameRoundTripTest extends LengthFieldFrameTestSupport {
    @Test
    public void coder_1_case1() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            client.sendData(ByteBuf.wrap(new byte[] { 0, 4, 1, 2, 3, 4, 0, 2, 1, 2, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 1, 1, 99, 99 })).get(3, TimeUnit.SECONDS);
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case1(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_1_case2() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            client.sendData(ByteBuf.wrap(new byte[] { 0, 4, 1, 2, 3, 4, 0, 2, 1, 2, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 1, 1, 99, 99 })).get(3, TimeUnit.SECONDS);
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case2(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_1_case3() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    1, ByteOrder.BIG_ENDIAN, 2, 3);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            client.sendData(ByteBuf.wrap(new byte[] { 1, 0, 4, 1, 2, 3, 4, 2, 0, 2, 1, 2, 3, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8, 4, 0, 0, 5, 0, 1, 1, 6, 99, 99 })).get(3, TimeUnit.SECONDS);
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case2(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_2_case1() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            byte[] bytes1 = new byte[] { 0, 4, 1, 2, 3, 4, 0, 2, 1, 2, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 1, 1, 99, 99 };
            for (byte b : bytes1) {
                client.sendData(ByteBuf.wrap(new byte[] { b })).get(3, TimeUnit.SECONDS);
            }
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case1(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_2_case2() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            byte[] bytes1 = new byte[] { 0, 4, 1, 2, 3, 4, 0, 2, 1, 2, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 1, 1, 99, 99 };
            for (byte b : bytes1) {
                client.sendData(ByteBuf.wrap(new byte[] { b })).get(3, TimeUnit.SECONDS);
            }
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case2(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_2_case3() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    1, ByteOrder.BIG_ENDIAN, 2, 3);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            byte[] bytes1 = new byte[] { 1, 0, 4, 1, 2, 3, 4, 2, 0, 2, 1, 2, 3, 0, 8, 1, 2, 3, 4, 5, 6, 7, 8, 4, 0, 0, 5, 0, 1, 1, 6, 99, 99 };
            for (byte b : bytes1) {
                client.sendData(ByteBuf.wrap(new byte[] { b })).get(3, TimeUnit.SECONDS);
            }
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case2(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_3_case1() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            client.sendData(ByteBuf.wrap(new byte[] { 0 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 4, 1 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 2, 3, 4, 0 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 2, 1, 2, 0, 8, 1, 2, 3 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 4, 5, 6, 7, 8, 0, 0, 0, 1, 1, 99, 99 })).get(3, TimeUnit.SECONDS);
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case1(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_3_case2() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            client.sendData(ByteBuf.wrap(new byte[] { 0 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 4, 1 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 2, 3, 4, 0 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 2, 1, 2, 0, 8, 1, 2, 3 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 4, 5, 6, 7, 8, 0, 0, 0, 1, 1, 99, 99 })).get(3, TimeUnit.SECONDS);
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case2(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_3_case3() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    1, ByteOrder.BIG_ENDIAN, 2, 3);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        //
        try {
            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            Queue<ByteBuf> rcvData = new ArrayDeque<>();
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            client.sendData(ByteBuf.wrap(new byte[] { 1, 0 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 4, 1 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 2, 3, 4, 2, 0 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 2, 1, 2, 3, 0, 8, 1, 2, 3 })).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 4, 5, 6, 7, 8, 4, 0, 0, 5, 0, 1, 1 })).get(3, TimeUnit.SECONDS);
            server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assert rcvData.size() == 5;
            coderTest1_case2(rcvData);
        } finally {
            closeTransport(neta, transfer);
        }
    }

    @Test
    public void coder_littleEndian() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.LITTLE_ENDIAN, 2, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // LE: length 4 -> bytes [4, 0]
        client.sendData(ByteBuf.wrap(new byte[] { 4, 0, 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 4, new byte[] { 1, 2, 3, 4 });
    }

    @Test
    public void coder_lengthField_1byte() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 1, 1);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // 1-byte length field: length=3
        client.sendData(ByteBuf.wrap(new byte[] { 3, 10, 20, 30 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 3, new byte[] { 10, 20, 30 });
    }

    @Test
    public void coder_lengthField_3bytes() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 3, 3);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // 3-byte length field: length=2 -> [0, 0, 2]
        client.sendData(ByteBuf.wrap(new byte[] { 0, 0, 2, 10, 20 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 2, new byte[] { 10, 20 });
    }

    @Test
    public void coder_lengthField_4bytes() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 4, 4);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // 4-byte length field: length=3 -> [0, 0, 0, 3]
        client.sendData(ByteBuf.wrap(new byte[] { 0, 0, 0, 3, 10, 20, 30 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 3, new byte[] { 10, 20, 30 });
    }

    @Test
    public void coder_lengthAdjustment_positive() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            // length field value = body length - 2, so lengthAdjustment = +2
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // length field says 2, but actual body is 2+2=4 bytes
        client.sendData(ByteBuf.wrap(new byte[] { 0, 2, 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 4, new byte[] { 1, 2, 3, 4 });
    }

    @Test
    public void coder_lengthAdjustment_negative() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            // length field includes header length, so lengthAdjustment = -2
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2, -2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // length field says 6 (includes 2-byte header), actual body = 6-2=4 bytes
        client.sendData(ByteBuf.wrap(new byte[] { 0, 6, 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 4, new byte[] { 1, 2, 3, 4 });
    }

    @Test
    public void coder_zeroLengthBody() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // length=0, strip header -> empty frame
        client.sendData(ByteBuf.wrap(new byte[] { 0, 0 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 0, new byte[0]);
    }
}
