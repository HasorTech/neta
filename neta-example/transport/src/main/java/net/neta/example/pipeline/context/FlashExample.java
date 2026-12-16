/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.context;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 从管线外分两次发布事件。第一次 A 写入临时值，B 可见。第二次 A 不写，B 读到空。
 *
 * <pre>{@code
 * fireEvent(one) -> A [tag=red] -> B -> red
 * fireEvent(two) -> A [       ] -> B -> null
 * }</pre>
 */
public class FlashExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                channel.fireEvent(String.class, "one");
                channel.fireEvent(String.class, "two");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.addLastDecoder("A", new Listener());
            pip.addLastDecoder("B", new Listener());
        };
    }

    private static final class Listener implements ProtoHandler<ByteBuf, ByteBuf> {
        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String name) {
                String node = context.getStackName();
                if (StringUtils.equals(node, "A") && StringUtils.equals(name, "one")) {
                    context.flash("tag", "red");
                }

                String tag = context.flash("tag");
                System.out.printf("[%s] onEvent(%s) tag=%s%n", node, name, tag);
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> target) {
            target.offerMessage(source);
            return ProtoStatus.Next;
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
