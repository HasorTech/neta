/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

public class TcpWriteDeliveryTest extends AbstractSoTest {
    @Test
    public void serverSayHelloTest_01() throws Throwable {
        byte[] greeting = "Hello from server.\n".getBytes(US_ASCII);
        try (NetManager server = new NetManager(globalConf())) {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), ProtoHelper.standard().build(), tcpConfig(2, 30));
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                listen.waitAnyAccept();
                listen.findChannel(2).sendData(greeting);
                assertReceived(client, greeting);
            }
        }
    }

    @Test
    public void serverSayHelloTest_02() throws Throwable {
        byte[] greeting = "Hello from server.\n".getBytes(US_ASCII);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onActive(ProtoContext context) throws Throwable {
                context.sendData(ByteBuf.wrap(greeting));
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }
        }).build();

        try (NetManager server = new NetManager(globalConf())) {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), initializer, tcpConfig(2, 30));
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                assertReceived(client, greeting);
            }
        }
    }

    @Test
    public void serverEchoTest() throws Throwable {
        byte[] request = "Hello from client.\n".getBytes(US_ASCII);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder((context, src, dst) -> {
            while (src.hasMore()) {
                context.sendData(src.takeMessage());
            }
            return ProtoStatus.Next;
        }).build();

        try (NetManager server = new NetManager(new NetConfig())) {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                client.getOutputStream().write(request);
                assertReceived(client, request);
            }
        }
    }

    @Test
    public void sendWaitFinishTest_01() throws Throwable {
        byte[] greeting = "Hello from server.\n".getBytes(US_ASCII);
        try (NetManager server = new NetManager(globalConf())) {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), ProtoHelper.standard().build(), tcpConfig(2, 32));
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                listen.waitAnyAccept();
                listen.findChannel(2).sendData(greeting).get(5, TimeUnit.SECONDS);
                assertReceived(client, greeting);
            }
        }
    }

    private static void assertReceived(Socket client, byte[] expected) throws IOException {
        client.setSoTimeout(5000);
        assertArrayEquals(expected, client.getInputStream().readNBytes(expected.length));
    }
}
