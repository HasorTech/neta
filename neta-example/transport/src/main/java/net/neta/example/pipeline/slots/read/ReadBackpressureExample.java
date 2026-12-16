/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.read;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 对端一次写入 AB。TCP 每次最多读 1 字节，管线入口只能存 1 条消息。
 * A 占住槽位时，B 还没进入管线。ready 让处理器取走 A，TCP 才继续读 B。
 *
 * <pre>{@code
 * TCP: AB -> read A -> [A] -> pause
 * ready   -> take A -> [ ] -> resume
 * TCP: B  -> read B -> [B] -> take B
 * }</pre>
 */
public class ReadBackpressureExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            // 每次最多读一个字节，确保 A、B 分别占用一次读取。
            var config = TcpProvider.newConfig();
            config.setSwapRcvBuf(1);
            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), config);
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                System.out.println("[对端] 一次写入 AB，共 2 字节");
                peer.getOutputStream().write("AB".getBytes(StandardCharsets.UTF_8));
                var input = peer.getInputStream();
                if (input.read() != '?' || !channel.isReadBackpressured() || channel.getRcvBytes() != 1) {
                    throw new IOException("expected A to fill the receive queue");
                }
                show(channel);

                // 只解除消费限制。入口空出后，TCP 会自动继续读取 B。
                System.out.println("[应用] 发布 ready，允许消费");
                channel.fireEvent(String.class, "ready");
                if (input.read() != 'A' || input.read() != 'B' || channel.isReadBackpressured() || channel.getRcvBytes() != 2) {
                    throw new IOException("expected AB after resuming reads");
                }
                show(channel);
                System.out.println("[对端] 依次收到 A、B");
            }
        }
    }

    public static ProtoInitializer initializer() {
        // 槽位按消息计数。每条消息只有 1 字节，由上面的 setSwapRcvBuf(1) 决定。
        var limit = new ProtoConfig();
        limit.setRcvSlotSize(1);

        return pip -> {
            ProtoHelper.standard()//
                    .nextDecoder("input", limit, new Receiver())//
                    .config(pip);
        };
    }

    private static void show(NetChannel channel) {
        System.out.printf("[连接] 累计接收 %d 字节，读取反压 = %s%n", channel.getRcvBytes(), channel.isReadBackpressured());
    }

    private static final class Receiver implements ProtoHandler<ByteBuf, ByteBuf> {
        private boolean ready;

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal && StringUtils.equals("ready", signal)) {
                this.ready = true;
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> target) {
            if (!source.hasMore()) {
                return ProtoStatus.Next;
            }

            // 入口只有一个槽位，每次只观察当前这一条。peek 不消费消息。
            ByteBuf data = source.peekMessage();
            int size = data.readableBytes();
            String text = data.getString(0, size, StandardCharsets.UTF_8);
            if (!this.ready) {
                System.out.printf("[管线] 保留 %s，当前可读 %d 字节，队列占用 %d/%d%n", text, size, source.queueSize(), source.getCapacity());
                // 先发一个提示符，保留 A 占用唯一的接收槽位。
                context.sendData(ByteBuf.wrap(new byte[] { '?' }));
                return ProtoStatus.Stop;
            }

            ByteBuf message = source.takeMessage();
            System.out.printf("[管线] 取出 %s，本次 %d 字节，队列占用 %d/%d%n", text, size, source.queueSize(), source.getCapacity());
            context.sendData(message);
            return ProtoStatus.Next;
        }
    }
}
