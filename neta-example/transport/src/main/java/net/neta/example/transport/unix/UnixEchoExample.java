/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.unix;
import java.net.UnixDomainSocketAddress;
import java.nio.file.Files;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.unix.UnixSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/** 同一路径上的 Unix 域套接字收发，无需 IP 和端口。 */
public class UnixEchoExample {
    public static void main(String[] args) throws Exception {
        var directory = Files.createTempDirectory("neta-");
        var address = UnixDomainSocketAddress.of(directory.resolve("echo.sock"));
        ProtoInitializer text = ctx -> {
            ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
            ctx.addLast("text", new StringDuplex());
        };

        try (var neta = new NetManager()) {
            var reply = new CompletableFuture<String>();
            neta.subscribe(PlayLoad::isInbound, message -> {
                NetChannel channel = (NetChannel) message.getSource();
                if (channel.isServer()) {
                    channel.sendData("echo:" + message.getData() + "\n");
                } else {
                    reply.complete((String) message.getData());
                }
            });

            neta.bind(address, text, new UnixSoConfig());
            var client = neta.connectSync(address, text, new UnixSoConfig());
            client.sendData("ping\n").get(5, TimeUnit.SECONDS);
            System.out.println(reply.get(5, TimeUnit.SECONDS));
        } finally {
            Files.deleteIfExists(directory);
        }
    }
}
