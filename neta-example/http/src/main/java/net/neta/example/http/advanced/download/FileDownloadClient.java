/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.download;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.neta.example.http.support.TomcatServer;

/**
 * 客户端收到一段就写一段，直到最后一个正文对象。
 * <pre>{@code
 * GET /download -> HttpContent -> ... -> LastHttpContent
 *                       |                       |
 *                       +------> file <---------+
 * }</pre>
 */
public class FileDownloadClient {
    public static void main(String[] args) throws Exception {
        var soConfig = TcpProvider.newConfig();

        // 为了看清写入过程，限制每个正文对象最多 4 字节。
        ProtoInitializer initializer = HttpBoot.client().http1(h -> h.maxChunkSize(4)).onHttp(ctx -> {
            // 不聚合响应，直接订阅各个 HttpContent。
        }).build();

        //
        var file = Files.createTempFile("neta-download-", ".txt");
        try (var peer = TomcatServer.startDownload(); var output = Files.newOutputStream(file); NetManager neta = new NetManager()) {
            var finished = new ArrayBlockingQueue<Boolean>(1);
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!(payload.getData() instanceof HttpObject part)) {
                    System.err.println(payload.getError());
                    finished.offer(false);
                    return;
                }

                try {
                    if (part.isBad()) {
                        throw new IOException(part.badReason());
                    }
                    if (part instanceof HttpResponse response && response.status().code() != 200) {
                        throw new IOException("下载失败  " + response.status());
                    }

                    if (part instanceof HttpContent content) {
                        // LastHttpContent 也可能有正文，先写入再通知主线程。
                        byte[] bytes = content.content().asByteArray();
                        output.write(bytes);
                        System.out.println("写入  " + bytes.length + " 字节");
                        if (content instanceof LastHttpContent) {
                            output.flush();
                            finished.offer(true);
                        }
                    }
                } catch (IOException e) {
                    System.err.println(e);
                    finished.offer(false);
                } finally {
                    part.release();
                }
            });

            //
            var channel = neta.connectSync(peer.getAddress(), initializer, soConfig);
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/download");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(request);

            if (!Boolean.TRUE.equals(finished.poll(10, TimeUnit.SECONDS))) {
                throw new IOException("下载未完成");
            }
            System.out.println("下载完成  " + Files.size(file) + " 字节");
        } finally {
            Files.deleteIfExists(file);
        }
    }
}
