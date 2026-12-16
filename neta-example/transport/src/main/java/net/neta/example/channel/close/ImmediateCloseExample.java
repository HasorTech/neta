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
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 与 WriteDrainExample 发送相同的消息。closeNow() 不等发送队列排空，已写入 TCP 的部分仍可能到达对端，具体字节数取决于发送进度。
 *
 * <pre>{@code
 * Neta  sendData(A) -> closeNow() -> pending write fails
 * peer  read available bytes
 * }</pre>
 */
public class ImmediateCloseExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.setReceiveBufferSize(16 * 1024);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            var config = TcpProvider.newConfig();
            config.setSoSndBuf(4096);
            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), textEncoder(), config);
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                // 对端暂不读取，让本地发送队列保留未写完的数据。
                String payload = "A".repeat(512 * 1024);
                var sent = channel.sendData(payload);
                System.out.println("关闭前积压字节数 = " + channel.getPendingSendBytes());

                channel.closeNow();
                if (sent.getCause() == null) {
                    throw new IOException("未观察到被中断的发送任务");
                }
                System.out.println("发送任务失败 = " + sent.getCause().getClass().getSimpleName());
                System.out.println("对端实际收到 " + peer.getInputStream().readAllBytes().length + " 字节");
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return ProtoHelper.standard()//
                .nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8))//
                .build();
    }
}
