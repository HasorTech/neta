/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

public class TcpReadFailureTest extends TcpReadTestSupport {
    @Test
    public void rcvThrowTest_01() throws Throwable {
        AtomicBoolean rcvErr1 = new AtomicBoolean(false);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder("L1", new ProtoHandler<ByteBuf, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<String> dst) throws Throwable {
                throw new IllegalStateException("L1 Throw");
            }
        }).nextDecoder(new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) throws Throwable {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) throws Throwable {
                if (StringUtils.equals(e.getMessage(), "L1 Throw")) {
                    rcvErr1.set(true);
                } //exception is handled
                return ProtoStatus.Next;
            }
        }).build();

        // start server
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(2, 30);
        NetConfig netConfig = globalConf();
        netConfig.setPrintLog(false);

        NetManager server = new NetManager(netConfig);
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        // client: send a lot of pack
        Socket client = new Socket("127.0.0.1", safePort);
        OutputStream soOut = client.getOutputStream();
        soOut.write(1);
        soOut.flush();

        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) context.findChannel(2);
        ThreadUtils.sleep(500);

        assert !channel.isClose();
        assert rcvErr1.get();

        server.shutdown();
    }

    @Test
    public void rcvThrowTest_02() throws Throwable {
        AtomicBoolean rcvErr1 = new AtomicBoolean(false);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder("L1", new ProtoHandler<ByteBuf, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<String> dst) {
                throw new IllegalStateException("L1 Throw");
            }
        }).nextDecoder(new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                if (StringUtils.equals(e.getMessage(), "L1 Throw")) {
                    rcvErr1.set(true);
                }
                throw new IllegalArgumentException(); //Additional exceptions,Cause connection closure.
            }
        }).build();

        // start server
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(2, 30);
        NetConfig netConfig = globalConf();
        netConfig.setPrintLog(false);

        NetManager server = new NetManager(netConfig);
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        // client: send a lot of pack
        Socket client = new Socket("127.0.0.1", safePort);
        OutputStream soOut = client.getOutputStream();
        soOut.write(1);
        soOut.flush();

        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) context.findChannel(2);
        ThreadUtils.sleep(500);

        assert channel.isClose();
        assert rcvErr1.get();

        server.shutdown();
    }
}
