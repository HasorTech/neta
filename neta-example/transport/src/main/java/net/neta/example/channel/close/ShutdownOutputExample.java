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
 * 用输出半关闭标记请求结束。对端读到 EOF 后发送答复，本地仍能接收。
 *
 * <pre>{@code
 * Neta -> ping -> FIN -> peer
 * Neta <- pong        <- peer
 * }</pre>
 */
public class ShutdownOutputExample {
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

                channel.sendData("ping");
                channel.shutdownOutput().get(5, TimeUnit.SECONDS);
                System.out.println("输入已关闭 = " + channel.isInputClosed() + "，输出已关闭 = " + channel.isOutputClosed());

                // 请求没有长度或分隔符，对端通过 EOF 确定请求已收完。
                String request = new String(peer.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                if (!StringUtils.equals("ping", request)) {
                    throw new IOException("对端未收到完整请求");
                }
                System.out.println("对端收到 " + request + " 和 EOF");
                peer.getOutputStream().write("pong\n".getBytes(StandardCharsets.UTF_8));

                String reply = inbox.poll(5, TimeUnit.SECONDS);
                if (!StringUtils.equals("pong", reply)) {
                    throw new IOException("未收到答复");
                }
                System.out.println("收到答复 " + reply);
            }
        }
    }

    private static ProtoInitializer textLines() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8));
    }
}
