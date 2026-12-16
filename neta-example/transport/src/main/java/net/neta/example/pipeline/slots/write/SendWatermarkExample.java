/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.write;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 发送 A、B、C 达到高水位后，故意继续发送 D。对端逐条读取，观察本地发送积压量和可写状态。
 *
 * <pre>{@code
 * send  A (256 KiB) -> B (128 KiB) -> C (128 KiB) -> D (64 KiB)
 * read  A           -> B           -> C           -> D
 * }</pre>
 */
public class SendWatermarkExample {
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

                channel.setSendBufferWatermarks(128 * 1024, 512 * 1024);
                System.out.println("低水位 128 KiB，高水位 512 KiB");
                System.out.println("操作    积压字节  可写   状态");
                var log = new WatermarkLog(channel);
                log.show("初始  ");

                // 对端暂不读取，先连续发送三条消息。
                String a = "A".repeat(256 * 1024);
                String b = "B".repeat(128 * 1024);
                String c = "C".repeat(128 * 1024);
                String d = "D".repeat(64 * 1024);
                channel.sendData(a);
                log.show("发送 A");
                channel.sendData(b);
                log.show("发送 B");
                channel.sendData(c);
                log.show("发送 C");

                // 高水位只改变可写状态，继续发送 D 仍能入队。
                channel.sendData(d);
                log.show("发送 D");

                read(peer, a);
                log.show("消费 A");
                read(peer, b);
                log.show("消费 B");
                read(peer, c);
                log.show("消费 C");
                read(peer, d);
                log.show("消费 D");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8))//
                .config(pip);
    }

    private static void read(Socket peer, String expected) throws IOException, InterruptedException {
        byte[] bytes = peer.getInputStream().readNBytes(expected.length());
        if (!StringUtils.equals(expected, new String(bytes, StandardCharsets.US_ASCII))) {
            throw new IOException("unexpected payload");
        }

        // 每条消息读完后停顿一下再采样。发送端异步更新计数，实际数值可能随调度变化。
        Thread.sleep(50);
    }

    private static class WatermarkLog {
        private final NetChannel channel;
        private       Boolean    lastWritable;

        private WatermarkLog(NetChannel channel) {
            this.channel = channel;
        }

        private void show(String step) {
            long pending = this.channel.getPendingSendBytes();
            boolean writable = this.channel.isWritable();
            String state;
            if (this.lastWritable != null && this.lastWritable != writable) {
                state = writable ? "解除反压" : "触发反压";
            } else {
                state = writable ? "正常" : "反压中";
            }

            System.out.printf("%s  %8d  %-5s  %s%n", step, pending, writable, state);
            this.lastWritable = writable;
        }
    }
}
