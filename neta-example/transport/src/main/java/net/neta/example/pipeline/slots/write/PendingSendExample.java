/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.write;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/** 用一个慢编码器演示待编码请求占用和释放槽位的过程。 */
public class PendingSendExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            var started = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            var channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(started, resume), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                channel.sendData("A");
                try {
                    if (!started.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("编码器未启动");
                    }
                    channel.sendData("B");
                    System.out.println("发送入口可写 = " + channel.isWritable());
                    if (!(channel.sendData("C").getCause() instanceof ProtoFullException)) {
                        throw new IOException("队列已满，应拒绝 C");
                    }
                } finally {
                    resume.countDown();
                }
                while (!channel.isWritable()) {
                    channel.whenWritable().get(5, TimeUnit.SECONDS);
                }
                channel.sendData("C").get(5, TimeUnit.SECONDS);
                String result = new String(peer.getInputStream().readNBytes(3), StandardCharsets.UTF_8);
                if (!"ABC".equals(result)) {
                    throw new IOException("收到 " + result);
                }
                System.out.println("对端收到 " + result);
            }
        }
    }

    static ProtoInitializer initializer(CountDownLatch started, CountDownLatch resume) {
        ProtoConfig slots = new ProtoConfig();
        slots.setSndSlotSize(1);
        return pip -> pip.nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8)).<String>nextEncoder("slow", slots, (context, source, target) -> {
            while (source.hasMore() && target.hasSlot()) {
                // 仅用于演示，实际编码器应避免阻塞工作线程。
                String message = source.takeMessage();
                started.countDown();
                if (!resume.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("等待恢复编码超时");
                }
                target.offerMessage(message);
            }
            return ProtoStatus.Next;
        });
    }
}
