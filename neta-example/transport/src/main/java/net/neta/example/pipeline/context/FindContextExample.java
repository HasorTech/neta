/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.context;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 收到响应后，从管线外分别读取根节点和 upper 分支中的同类型附件。路径按路由节点名、分支名成对填写。
 *
 * <pre>{@code
 * channel -> root                  -> plain
 *         -> router -> upper       -> uppercase
 * }</pre>
 */
public class FindContextExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                peer.getOutputStream().write("abc\n".getBytes(StandardCharsets.UTF_8));
                expect("ABC", read(peer));

                String root = channel.findProtoContext(String.class);
                String upper = channel.findProtoContextByPath(String.class, "router", "upper");
                System.out.println("根管线=" + root + "，upper 分支=" + upper);
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.context(String.class, "plain");
            pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .nextRouteAsStatic("router", (context, incoming, outgoing) -> {
                        return "upper";
                    }, routes -> {
                        routes.branch("upper", branch -> {
                            branch.nextDecoder("convert", (context, source, target) -> {
                                context.context(String.class, "uppercase");
                                while (source.hasMore()) {
                                    context.sendData(source.takeMessage().toUpperCase(java.util.Locale.ROOT) + "\n");
                                }
                                return ProtoStatus.Next;
                            });
                        });
                    });
        };
    }

    private static String read(Socket peer) throws IOException {
        peer.setSoTimeout(5000);
        return new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8)).readLine();
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
