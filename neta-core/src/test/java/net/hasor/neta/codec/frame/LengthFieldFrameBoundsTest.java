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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.LengthFieldBasedFrameHandler;
import net.hasor.neta.codec.TooLongFrameException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class LengthFieldFrameBoundsTest extends LengthFieldFrameTestSupport {
    @Test
    public void coder_frameMaxSize_exceeded() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        Queue<ByteBuf> rcvData = new ArrayDeque<>();

        try {
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            }, VrtSoConfig.asServer());
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
                // frameMaxSize = 5
                LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                        0, ByteOrder.BIG_ENDIAN, 2, 0, 0, 5);
                ctx.addLastEncoder("", handler);
            }, VrtSoConfig.asClient());

            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            // frame says length=10, exceeds maxSize=5
            ExecutionException failure = assertThrows(ExecutionException.class, () -> client.sendData(ByteBuf.wrap(new byte[] { 0, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 })).get(3, TimeUnit.SECONDS));
            assertInstanceOf(TooLongFrameException.class, failure.getCause());
            assert rcvData.isEmpty();
        } finally {
            try {
                closeTransport(neta, transfer);
            } finally {
                ByteBuf buffer;
                while ((buffer = rcvData.poll()) != null) {
                    buffer.free();
                }
            }
        }
    }

    @Test
    public void coder_negativeFrameLength() throws Throwable {
        NetManager neta = new NetManager();
        VrtTransfer transfer = null;
        Queue<ByteBuf> rcvData = new ArrayDeque<>();

        try {
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            }, VrtSoConfig.asServer());
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
                // lengthAdjustment = -100, making effective length negative
                LengthFieldBasedFrameHandler handler = new LengthFieldBasedFrameHandler(//
                        0, ByteOrder.BIG_ENDIAN, 2, 0, -100);
                ctx.addLastEncoder("", handler);
            }, VrtSoConfig.asClient());

            transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            server.subscribe(d -> rcvData.offer((ByteBuf) d.getData()));

            // field says length=2, adjusted = 2 + (-100) = -98
            ExecutionException failure = assertThrows(ExecutionException.class, () -> client.sendData(ByteBuf.wrap(new byte[] { 0, 2, 1, 2 })).get(3, TimeUnit.SECONDS));
            assertInstanceOf(BadFrameException.class, failure.getCause());
            assert rcvData.isEmpty();
        } finally {
            try {
                closeTransport(neta, transfer);
            } finally {
                ByteBuf buffer;
                while ((buffer = rcvData.poll()) != null) {
                    buffer.free();
                }
            }
        }
    }
}
