/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.close;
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
 * 对端发完 AB 就关闭输出。A 暂占唯一槽位，放行后依次回显 A、B，最后用 ! 表示收到输入关闭事件。
 *
 * <pre>{@code
 * peer -> AB     -> FIN
 *
 * Neta    hold A -> ready -> echo A -> echo B -> SoInputCloseEvent
 * peer    ?                  A         B         !
 * }</pre>
 */
public class ReadDrainExample {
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

                peer.getOutputStream().write("AB".getBytes(StandardCharsets.UTF_8));
                peer.shutdownOutput();
                var input = peer.getInputStream();
                if (input.read() != '?' || !channel.isReadBackpressured() || channel.getRcvBytes() != 1) {
                    throw new IOException("expected A to fill the receive queue");
                }
                System.out.println("对端已关闭输出，A 仍在队列中，输入已关闭 = " + channel.isInputClosed());

                channel.fireEvent(String.class, "ready");
                String reply = new String(input.readNBytes(3), StandardCharsets.UTF_8);
                System.out.println("对端收到 " + reply + "，! 表示输入关闭事件");
                if (!StringUtils.equals("AB!", reply)) {
                    throw new IOException("输入关闭事件应排在 A、B 之后");
                }
            }
        }
    }

    public static ProtoInitializer initializer() {
        var limit = new ProtoConfig();
        limit.setRcvSlotSize(1);

        return pip -> ProtoHelper.standard()//
                .nextDecoder("input", limit, new Receiver())//
                .config(pip);
    }

    private static final class Receiver implements ProtoHandler<ByteBuf, ByteBuf> {
        private boolean ready;

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal && StringUtils.equals("ready", signal)) {
                this.ready = true;
            } else if (event.getData() instanceof SoInputCloseEvent) {
                context.sendData(ByteBuf.wrap(new byte[] { '!' }));
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> target) {
            if (!this.ready && source.hasMore()) {
                // 先发一个提示符，保留 A 占用唯一的接收槽位。
                context.sendData(ByteBuf.wrap(new byte[] { '?' }));
                return ProtoStatus.Stop;
            }
            while (source.hasMore()) {
                context.sendData(source.takeMessage());
            }
            return ProtoStatus.Next;
        }
    }
}
