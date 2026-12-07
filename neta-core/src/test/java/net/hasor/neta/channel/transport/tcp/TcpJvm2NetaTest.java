/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class TcpJvm2NetaTest extends AbstractSoTest {
    @Test
    public void jvm2Neta_1() throws Throwable {
        byte[] expected = "Hello TCP".getBytes(StandardCharsets.US_ASCII);
        ByteArrayOutputStream received = new ByteArrayOutputStream();
        Queue<ByteBuf> retained = new ConcurrentLinkedQueue<>();
        CompletableFuture<Void> inputFinished = new CompletableFuture<>();
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, String>() {
            private boolean inputEnded;

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<String> dst) {
                while (src.hasMore()) {
                    ByteBuf data = src.takeMessage();
                    try {
                        retained.add(data.retain());
                        byte[] bytes = new byte[data.readableBytes()];
                        data.readBytes(bytes);
                        received.writeBytes(bytes);
                    } finally {
                        data.release();
                    }
                }
                if (this.inputEnded) {
                    inputFinished.complete(null);
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    this.inputEnded = true;
                }
                return true;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                inputFinished.completeExceptionally(error);
                return ProtoStatus.Next;
            }
        }).build();
        NetManager neta = new NetManager();

        try {
            NetListen server = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer, tcpConfig(8, 2));
            try (Socket client = new Socket("127.0.0.1", server.getListenPort())) {
                client.getOutputStream().write(expected);
                client.getOutputStream().flush();
                client.shutdownOutput();
                inputFinished.get(5, TimeUnit.SECONDS);
            }

            org.junit.jupiter.api.Assertions.assertArrayEquals(expected, received.toByteArray());
            org.junit.jupiter.api.Assertions.assertTrue(retained.size() >= 5, "a two-byte read buffer must fragment this message");
            for (ByteBuf data : retained)
                org.junit.jupiter.api.Assertions.assertEquals(1, data.refCnt(), "only the observer reference remains");
        } finally {
            try {
                neta.shutdown();
            } finally {
                for (ByteBuf data : retained)
                    data.release();
            }
        }
    }
}
