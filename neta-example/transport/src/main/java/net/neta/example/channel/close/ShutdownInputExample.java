/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.channel.close;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 收到一行请求后主动停止读取，仍可通过同一连接发送答复。
 *
 * <pre>{@code
 * peer -> ping -> Neta.shutdownInput()
 * peer <- pong <- Neta.sendData()
 * }</pre>
 */
public class ShutdownInputExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            var inbox = new ArrayBlockingQueue<String>(1);
            neta.subscribe(PlayLoad::isInbound, message -> {
                if (message.getData() instanceof String line) {
                    inbox.offer(line);
                }
            });

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                String request = inbox.poll(5, TimeUnit.SECONDS);
                if (!StringUtils.equals("ping", request)) {
                    throw new IOException("未收到请求");
                }
                System.out.println("收到请求 " + request);

                channel.shutdownInput().get(5, TimeUnit.SECONDS);
                System.out.println("输入已关闭 = " + channel.isInputClosed() + "，输出已关闭 = " + channel.isOutputClosed());

                channel.sendData("pong").get(5, TimeUnit.SECONDS);
                String reply = new String(peer.getInputStream().readNBytes(4), StandardCharsets.UTF_8);
                if (!StringUtils.equals("pong", reply)) {
                    throw new IOException("对端未收到答复");
                }
                System.out.println("对端收到答复 " + reply);
            }
        }
    }

    private static ProtoInitializer textLines() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8));
    }
}
