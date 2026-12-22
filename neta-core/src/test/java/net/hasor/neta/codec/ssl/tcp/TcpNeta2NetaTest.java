/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl.tcp;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.MyRcvToListProtoHandler;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static net.hasor.neta.codec.AbstractSoTest.globalConf;
import static net.hasor.neta.codec.AbstractSoTest.tcpConfig;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
@Timeout(15)
public class TcpNeta2NetaTest extends AbstractSslTest {
    @Test
    public void neta_2_neta_1() throws Throwable {
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        NetManager neta = new NetManager(globalConf());
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.TLS_v1_2);
        TcpSoConfig tcpConf = tcpConfig(128, 4096);

        List<String> serverRcvData = new CopyOnWriteArrayList<>();
        List<String> clientRcvData = new CopyOnWriteArrayList<>();
        ProtoInitializer clientProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new MyRcvToListProtoHandler(clientRcvData));
        ProtoInitializer serverProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new MyRcvToListProtoHandler(serverRcvData));

        // server
        NetListen listen = neta.bind(address, serverProto, tcpConf);

        CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
        listen.onAccept(channel -> accepted.complete((NetChannel) channel));

        // client
        NetChannel clientSide = neta.connectAsync(listen.getLocalAddr(), clientProto, tcpConf).get();
        NetChannel serverSide = accepted.get(5, TimeUnit.SECONDS);

        // shake hands
        SslContext clientSslCtx = SslUtils.getSslContextFromRoot(clientSide);
        SslContext serverSslCtx = SslUtils.getSslContextFromRoot(serverSide);

        // wait shake hands
        while (!clientSslCtx.isReady() || !serverSslCtx.isReady()) {
            ThreadUtils.sleep(100);
        }

        assert clientSide.getMonitor().getSndCounterBytes() > 0;
        assert serverSide.getMonitor().getSndCounterBytes() > 0;

        neta.shutdown();
    }

    @Test
    public void neta_2_neta_2() throws Throwable {
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        NetManager neta = new NetManager(globalConf());
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.TLS_v1_2);
        TcpSoConfig tcpConf = tcpConfig(128, 4096);

        List<String> serverRcvData = new CopyOnWriteArrayList<>();
        List<String> clientRcvData = new CopyOnWriteArrayList<>();
        ProtoInitializer clientProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new MyRcvToListProtoHandler(clientRcvData));
        ProtoInitializer serverProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new MyRcvToListProtoHandler(serverRcvData));

        // server
        NetListen listen = neta.bind(address, serverProto, tcpConf);

        CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
        listen.onAccept(channel -> accepted.complete((NetChannel) channel));

        // client
        NetChannel clientSide = neta.connectAsync(listen.getLocalAddr(), clientProto, tcpConf).get();
        assert clientSide.getChannelId() == 2;
        Future<?> send1 = clientSide.sendData("Hello Server, this message form client.\n");

        // server
        NetChannel serverSide = accepted.get(5, TimeUnit.SECONDS);
        Future<?> send2 = serverSide.sendData("Hello Client, this message form server.\n");

        send1.get(5, TimeUnit.SECONDS);
        send2.get(5, TimeUnit.SECONDS);

        // wait finish
        while (serverRcvData.isEmpty() || clientRcvData.isEmpty()) {
            ThreadUtils.sleep(100);
        }
        assert StringUtils.equals(serverRcvData.get(0), "Hello Server, this message form client.");
        assert StringUtils.equals(clientRcvData.get(0), "Hello Client, this message form server.");
        neta.shutdown();
    }
}
