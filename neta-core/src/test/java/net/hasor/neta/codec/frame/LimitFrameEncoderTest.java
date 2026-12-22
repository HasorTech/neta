/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;
import net.hasor.neta.codec.LimitFrameHandler;
import org.junit.jupiter.api.Test;

public class LimitFrameEncoderTest extends LimitFrameTestSupport {
    @Test
    public void asEncoder_1() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(1, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 3;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(8) == 9;
        assert buf1.getByte(9) == 10;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 10;
        assert buf2.getByte(0) == 11;
        assert buf2.getByte(1) == 12;
        assert buf2.getByte(8) == 19;
        assert buf2.getByte(9) == 20;

        ByteBuf buf3 = rcvData.poll();
        assert buf3.readableBytes() == 6;
        assert buf3.getByte(0) == 21;
        assert buf3.getByte(1) == 22;
        assert buf3.getByte(4) == 25;
        assert buf3.getByte(5) == 26;
    }

    @Test
    public void asEncoder_2() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 3;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(8) == 9;
        assert buf1.getByte(9) == 10;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 10;
        assert buf2.getByte(0) == 11;
        assert buf2.getByte(1) == 12;
        assert buf2.getByte(8) == 19;
        assert buf2.getByte(9) == 20;

        ByteBuf buf3 = rcvData.poll();
        assert buf3.readableBytes() == 6;
        assert buf3.getByte(0) == 21;
        assert buf3.getByte(1) == 22;
        assert buf3.getByte(4) == 25;
        assert buf3.getByte(5) == 26;
    }

    @Test
    public void asEncoder_3() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(10, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 2;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(8) == 9;
        assert buf1.getByte(9) == 10;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 10;
        assert buf2.getByte(0) == 11;
        assert buf2.getByte(1) == 12;
        assert buf2.getByte(8) == 19;
        assert buf2.getByte(9) == 20;
    }

    @Test
    public void asEncoder_4() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 5, 6 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 3;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 6;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(2) == 3;
        assert buf1.getByte(3) == 4;
        assert buf1.getByte(4) == 5;
        assert buf1.getByte(5) == 6;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 10;
        assert buf2.getByte(0) == 7;
        assert buf2.getByte(1) == 8;
        assert buf2.getByte(8) == 15;
        assert buf2.getByte(9) == 16;

        ByteBuf buf3 = rcvData.poll();
        assert buf3.readableBytes() == 10;
        assert buf3.getByte(0) == 17;
        assert buf3.getByte(1) == 18;
        assert buf3.getByte(8) == 25;
        assert buf3.getByte(9) == 26;
    }

    @Test
    public void asEncoder_5() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(10, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 5, 6 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 2;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(8) == 9;
        assert buf1.getByte(9) == 10;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 10;
        assert buf2.getByte(0) == 11;
        assert buf2.getByte(1) == 12;
        assert buf2.getByte(8) == 19;
        assert buf2.getByte(9) == 20;
    }

    @Test
    public void asEncoder_6() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(10, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 3, 4 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 5, 6 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 7, 8, 9, 10 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 11, 12, 13, 14 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 15, 16 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(8) == 9;
        assert buf1.getByte(9) == 10;
    }

    @Test
    public void asEncoder_7() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(4, 10);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 3, 4 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 5, 6 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 7, 8, 9, 10 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 11, 12, 13, 14 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 15, 16 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 3;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 4;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(2) == 3;
        assert buf1.getByte(3) == 4;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 6;
        assert buf2.getByte(0) == 5;
        assert buf2.getByte(1) == 6;
        assert buf2.getByte(4) == 9;
        assert buf2.getByte(5) == 10;

        ByteBuf buf3 = rcvData.poll();
        assert buf3.readableBytes() == 4;
        assert buf3.getByte(0) == 11;
        assert buf3.getByte(1) == 12;
        assert buf3.getByte(2) == 13;
        assert buf3.getByte(3) == 14;
    }

    @Test
    public void asEncoder_singleByteFrames() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(1, 1);
            ctx.addLastEncoder("", handler);
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 3;

        assert rcvData.poll().getByte(0) == 1;
        assert rcvData.poll().getByte(0) == 2;
        assert rcvData.poll().getByte(0) == 3;
    }
}
