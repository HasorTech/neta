/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.status;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * B 自己回答 ping，返回 Stop 跳过入站 C。回复放进出站队列，本轮仍会执行出站处理。
 *
 * <pre>{@code
 * ping  -> A -> B (Stop)    C skipped
 * pong  <- A <- B
 * }</pre>
 */
public class StopExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "pong");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String, String>nextDuplex("A", (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
                    var source = receive ? rcvUp : sndUp;
                    var target = receive ? rcvDown : sndDown;
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        System.out.printf("[%s A] %s%n", receive ? "入站" : "出站", line.stripTrailing());
                        target.offerMessage(line);
                    }
                    return ProtoStatus.Next;
                })//
                .<String, String>nextDuplex("B", (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
                    if (receive && rcvUp.hasMore()) {
                        String line = rcvUp.takeMessage();
                        // 只放入 A 的发送队列，不主动调用 sendData 或 flush。
                        sndDown.offerMessage("pong\n");
                        System.out.println("[入站 B] 收到 " + line + "，排入 pong，返回 Stop");
                        return ProtoStatus.Stop;
                    }
                    return ProtoStatus.Next;
                })//
                .nextDecoder("C", (context, source, target) -> {
                    while (source.hasMore()) {
                        String line = source.takeMessage();
                        System.out.println("[入站 C] 回复 " + line);
                        context.sendData("echo:" + line + "\n");
                    }
                    return ProtoStatus.Next;
                })//
                .config(pip);
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
