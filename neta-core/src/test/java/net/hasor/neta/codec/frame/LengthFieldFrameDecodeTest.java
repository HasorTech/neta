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

public class LengthFieldFrameDecodeTest extends LengthFieldFrameTestSupport {
    @Test
    public void decoder_basic() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        client.sendData(ByteBuf.wrap(new byte[] { 0, 4, 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 4, new byte[] { 1, 2, 3, 4 });
    }

    @Test
    public void decoder_multipleFrames() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // two frames in one send
        client.sendData(ByteBuf.wrap(new byte[] {//
                0, 3, 10, 20, 30,  //
                0, 2, 40, 50 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 2;

        assertNextFrame(rcvData, 5, new byte[] { 0, 3, 10, 20, 30 });
        assertNextFrame(rcvData, 4, new byte[] { 0, 2, 40, 50 });
    }

    @Test
    public void decoder_fragmented_byteByByte() throws Throwable {
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                    0, ByteOrder.BIG_ENDIAN, 2, 2);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

        // send byte by byte
        byte[] data = new byte[] { 0, 3, 10, 20, 30 };
        for (byte b : data) {
            client.sendData(ByteBuf.wrap(new byte[] { b })).get(3, TimeUnit.SECONDS);
        }
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        assertNextFrame(rcvData, 3, new byte[] { 10, 20, 30 });
    }
}
