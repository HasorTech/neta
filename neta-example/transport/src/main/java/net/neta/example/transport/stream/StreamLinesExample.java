/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.stream;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.stream.StreamSoConfig;
import net.hasor.neta.channel.transport.stream.StreamSocketAddress;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDecoder;

/** InputStream -> 分行 -> 文本。只有输入，读到 EOF 后通道自动关闭。 */
public class StreamLinesExample {
    public static void main(String[] args) throws Exception {
        var input = new ByteArrayInputStream("one\ntwo\n".getBytes(StandardCharsets.UTF_8));
        var executor = Executors.newSingleThreadExecutor();
        try (var neta = new NetManager()) {
            var lines = new CountDownLatch(2);
            neta.subscribe(PlayLoad::isInbound, message -> {
                System.out.println(message.getData());
                lines.countDown();
            });

            neta.connectSync(new StreamSocketAddress(input, null), ctx -> {
                ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
                ctx.addLastDecoder("text", new StringDecoder(StandardCharsets.UTF_8));
            }, new StreamSoConfig(executor));
            if (!lines.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("未收到两行文本");
            }
        } finally {
            executor.shutdown();
        }
    }
}
