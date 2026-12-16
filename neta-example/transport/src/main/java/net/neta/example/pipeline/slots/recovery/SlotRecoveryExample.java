/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.recovery;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 一行拆出两条消息。下游取走第一条后，框架重新调度上游，客户端只写一次。
 *
 * <pre>{@code
 * work -> split -> forward -> reply[1]
 *
 * first -> [work-1, work-2] -> work-1
 * retry -> [work-2]         -> work-2
 * }</pre>
 */
public class SlotRecoveryExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("work\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "work-1");
            expect(replies, "work-2");
        }
    }

    public static ProtoInitializer initializer() {
        var limit = new ProtoConfig();
        limit.setRcvSlotSize(1);

        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("split", (context, source, target) -> {
                    while (source.hasMore()) {
                        String line = source.takeMessage();
                        target.offerMessage(List.of(line + "-1", line + "-2"));
                    }
                    return ProtoStatus.Next;
                }).<String>nextDecoder("forward", (context, source, target) -> {
                    while (source.hasMore()) {
                        if (!target.offerMessage(source.peekMessage())) {
                            // 留在源队列，返回 Next 让下游先消费。
                            System.out.println("waiting: " + source.peekMessage());
                            break;
                        }
                        // 下游已接收 peekMessage() 返回的消息，这里只将它从源队列移除，避免重复投递。
                        source.takeMessage();
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("reply", limit, (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println(reply);
    }
}
