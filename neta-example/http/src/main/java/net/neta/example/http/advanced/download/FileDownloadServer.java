/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.download;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Arrays;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import okhttp3.OkHttpClient;
import okhttp3.Request;

/**
 * 服务端通过 Content-Disposition 声明附件和下载文件名。
 * <pre>{@code
 * GET /download -> FullHttpRequest -> FullHttpResponse -> hello.txt
 * }</pre>
 */
public class FileDownloadServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = HttpBoot.server().http1().onHttp(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator());
        }).build();

        // 示例文件很小，直接把文件内容作为响应正文。
        try (var input = FileDownloadServer.class.getResourceAsStream("/download/hello.txt"); NetManager neta = new NetManager()) {
            byte[] file = input.readAllBytes();
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(file));
                        response.setHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_OCTET_STREAM);
                        response.setHeader(HttpHeaderNames.CONTENT_DISPOSITION, "attachment; filename=hello.txt");
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(file.length));

                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(response);
                    } finally {
                        request.release();
                    }
                }
            });

            //
            var listener = neta.bind(address, initializer, soConfig);
            downloadFile(listener.getListenPort(), file);
        }
    }

    private static void downloadFile(int port, byte[] expected) throws IOException {
        var request = new Request.Builder().url("http://127.0.0.1:" + port + "/download").build();
        try (var response = new OkHttpClient().newCall(request).execute()) {
            System.out.println("Content-Disposition: " + response.header("Content-Disposition"));
            byte[] file = response.body().bytes();
            if (response.code() != 200 || !Arrays.equals(expected, file)) {
                throw new IOException("下载内容不完整");
            }
            System.out.println("收到附件  " + file.length + " 字节");
        }
    }
}
