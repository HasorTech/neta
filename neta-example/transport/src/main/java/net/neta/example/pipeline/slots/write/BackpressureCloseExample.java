/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.write;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 准备发送 B 时等待可写通知。此时另一处代码关闭连接，生产者应结束等待并放弃 B。
 *
 * <pre>{@code
 * send A -> whenWritable() -> wait to send B
 * close  -> notification   -> SoCloseException
 * }</pre>
 */
public class BackpressureCloseExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.setReceiveBufferSize(16 * 1024);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            var config = TcpProvider.newConfig();
            config.setSoSndBuf(4096);
            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), config);
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                channel.setSendBufferWatermarks(4096, 8192);
                channel.sendData("A".repeat(512 * 1024));
                var notification = channel.whenWritable();
                System.out.println("准备发送 B，可写通知已完成 = " + notification.isDone());
                if (notification.isDone()) {
                    throw new IOException("未进入等待可写状态");
                }

                // 关闭立即结束可写等待，生产者无需等到对端开始读取。
                var closing = channel.close();
                if (!(notification.getCause() instanceof SoCloseException)) {
                    throw new IOException("可写等待未因关闭而失败", notification.getCause());
                }
                System.out.println("可写通知失败 = " + notification.getCause().getClass().getSimpleName() + "，放弃发送 B");

                // 对端读到 EOF 后结束本次连接。
                peer.getInputStream().transferTo(OutputStream.nullOutputStream());
                peer.shutdownOutput();
                closing.get(5, TimeUnit.SECONDS);
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8));
    }
}
