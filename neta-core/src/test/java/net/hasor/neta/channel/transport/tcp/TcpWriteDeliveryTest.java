/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

public class TcpWriteDeliveryTest extends AbstractSoTest {
    @Test
    public void serverSayHelloTest_01() throws Throwable {
        // server say Hello
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(2, 30);

        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ProtoHelper.standard().build(), tcpConf);
        Socket client = new Socket("127.0.0.1", safePort);

        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) server.findChannel(2);
        channel.sendData("Hello this message form server.\n".getBytes());

        Thread.sleep(1000); // wait network transfer

        // client: read echo data
        InputStream soIn = client.getInputStream();
        int available = soIn.available();
        byte[] rcvBytes = new byte[available];
        soIn.read(rcvBytes);

        // test result
        assert StringUtils.equals("Hello this message form server.\n", new String(rcvBytes));
        server.shutdown();
    }

    @Test
    public void serverSayHelloTest_02() throws Throwable {
        // server say Hello
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(2, 30);

        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onActive(ProtoContext context) throws Throwable {
                context.sendData(ByteBuf.wrap("Hello this message form server.\n".getBytes()));
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }
        }).build(), tcpConf);

        // client connect to Server
        Socket client = new Socket("127.0.0.1", safePort);
        listen.waitAnyAccept();
        Thread.sleep(1000); // wait network transfer

        // client: read echo data
        InputStream soIn = client.getInputStream();
        int available = soIn.available();
        byte[] rcvBytes = new byte[available];
        soIn.read(rcvBytes);

        // test result
        assert StringUtils.equals("Hello this message form server.\n", new String(rcvBytes));
        server.shutdown();
    }

    @Test
    public void serverEchoTest() throws Throwable {
        // server start
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        NetManager server = new NetManager(new NetConfig());
        NetListen listen = server.bind(address, ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                while (src.hasMore()) {
                    context.sendData(src.takeMessage());
                }
                return ProtoStatus.Next;
            }
        }).build(), TcpProvider.newConfig());

        // client start
        Socket client = new Socket("127.0.0.1", safePort);
        listen.waitAnyAccept();

        // client: say hello to server.
        OutputStream soOut = client.getOutputStream();
        soOut.write("Hello this message form client.\n".getBytes());
        soOut.flush();
        Thread.sleep(1000); // wait network transfer

        // client: rcv echo hello message
        InputStream soIn = client.getInputStream();
        int available = soIn.available();
        byte[] rcvBytes = new byte[available];
        soIn.read(rcvBytes);

        // test result
        assert StringUtils.equals("Hello this message form client.\n", new String(rcvBytes));
        server.shutdown();
    }

    @Test
    public void sendWaitFinishTest_01() throws Throwable {
        // server say Hello
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(2, 32);

        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ProtoHelper.standard().build(), tcpConf);
        Socket client = new Socket("127.0.0.1", safePort);

        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) server.findChannel(2);
        Future<?> future = channel.sendData("Hello this message form server.\n".getBytes());

        while (!future.isDone()) {
            ThreadUtils.sleep(100);
        }

        // client: read echo data
        InputStream soIn = client.getInputStream();
        int available = soIn.available();
        byte[] rcvBytes = new byte[available];
        soIn.read(rcvBytes);

        // test result
        assert StringUtils.equals("Hello this message form server.\n", new String(rcvBytes));
        server.shutdown();
    }
}
