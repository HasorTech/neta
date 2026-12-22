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

public class LimitFrameDecoderTest extends LimitFrameTestSupport {
    @Test
    public void asDecoder_1() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(1, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_2() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_3() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(10, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_4() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_4_2() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));
        transfer.setBatchSize(3);

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 5, 6 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 })).get(3, TimeUnit.SECONDS);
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
    public void asDecoder_5() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(10, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_6() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(10, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_7() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(4, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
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
    public void asDecoder_7_2() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(4, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));
        transfer.setBatchSize(6);

        //
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 3, 4 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 5, 6 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 7, 8, 9, 10 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 11, 12, 13, 14 })).get(3, TimeUnit.SECONDS);
        client.sendData(ByteBuf.wrap(new byte[] { 15, 16 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 2;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(1) == 2;
        assert buf1.getByte(8) == 9;
        assert buf1.getByte(9) == 10;

        ByteBuf buf2 = rcvData.poll();
        assert buf2.readableBytes() == 6;
        assert buf2.getByte(0) == 11;
        assert buf2.getByte(1) == 12;
        assert buf2.getByte(4) == 15;
        assert buf2.getByte(5) == 16;
    }

    @Test
    public void asDecoder_exactMaxLength() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // data exactly equals maxLength -> 1 frame
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 10;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(9) == 10;
    }

    @Test
    public void asDecoder_exactMinLength() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // data exactly equals minLength -> 1 frame
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 1;

        ByteBuf buf1 = rcvData.poll();
        assert buf1.readableBytes() == 5;
        assert buf1.getByte(0) == 1;
        assert buf1.getByte(4) == 5;
    }

    @Test
    public void asDecoder_belowMinLength() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(5, 10);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // data below minLength -> no frames
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.isEmpty();
    }

    @Test
    public void asDecoder_singleByteFrames() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(1, 1);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // min=1, max=1 -> each byte becomes a frame
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 3;

        assert rcvData.poll().getByte(0) == 1;
        assert rcvData.poll().getByte(0) == 2;
        assert rcvData.poll().getByte(0) == 3;
    }

    @Test
    public void asDecoder_minEqualsMax_nonDivisible() throws Throwable {
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            LimitFrameHandler handler = new LimitFrameHandler(3, 3);
            ctx.addLastDecoder("", handler);
        }, VrtSoConfig.asServer());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        server.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // 7 bytes with fixedLength 3 -> 2 frames (3+3), 1 byte left over
        client.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7 })).get(3, TimeUnit.SECONDS);
        server.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert rcvData.size() == 2;

        ByteBuf f1 = rcvData.poll();
        assert f1.readableBytes() == 3;
        assert f1.getByte(0) == 1;
        assert f1.getByte(2) == 3;

        ByteBuf f2 = rcvData.poll();
        assert f2.readableBytes() == 3;
        assert f2.getByte(0) == 4;
        assert f2.getByte(2) == 6;
    }
}
