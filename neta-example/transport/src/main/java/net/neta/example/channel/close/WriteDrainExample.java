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
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 提交一条大消息后立即调用 close()。对端读取到 EOF，核对消息是否完整。
 *
 * <pre>{@code
 * Neta  sendData(A) -> close() -> drain -> FIN
 * peer  read A      -> EOF
 * }</pre>
 */
public class WriteDrainExample {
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

                var closing = channel.close();
                System.out.println("调用 close() 后，关闭已完成 = " + closing.isDone());

                byte[] received = peer.getInputStream().readAllBytes();
                System.out.println("对端读到 EOF，共收到 " + received.length + " 字节");
                peer.shutdownOutput();
                sent.get(5, TimeUnit.SECONDS);
                closing.get(5, TimeUnit.SECONDS);
                if (!StringUtils.equals(payload, new String(received, StandardCharsets.UTF_8))) {
                    throw new IOException("消息未完整送达");
                }
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return ProtoHelper.standard()//
                .nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8))//
                .build();
    }
}
