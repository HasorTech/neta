/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.upload;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartDecoder;
import okhttp3.*;

/**
 * 从 multipart/form-data 请求中读取上传的文本文件。
 * <pre>{@code
 * hello.txt -> POST /upload -> FullHttpRequest -> MultipartDecoder -> FileUpload
 * }</pre>
 */
public class FileUploadServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        // 小文件示例，整个请求正文最多 1 MiB。
        ProtoInitializer initializer = HttpBoot.server().http1().onHttp(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator(1_048_576));
        }).build();

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        readFiles(request);
                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.NO_CONTENT));
                    } finally {
                        request.release();
                    }
                }
            });

            //
            var listener = neta.bind(address, initializer, soConfig);
            uploadFile(listener.getListenPort());
        }
    }

    private static void readFiles(FullHttpRequest request) {
        String type = request.getString(HttpHeaderNames.CONTENT_TYPE);
        String boundary = MultipartDecoder.extractBoundary(type);
        var parts = MultipartDecoder.decode(request.content(), boundary);
        try {
            for (var file : parts) {
                var data = file.content();
                System.out.println("文件名  " + file.filename());
                System.out.println("文件大小  " + data.readableBytes() + " 字节");
                System.out.println("文件内容  " + data.getString(0, data.readableBytes(), StandardCharsets.UTF_8).strip());
            }
        } finally {
            // 每个分段都持有自己的缓冲区引用。
            parts.forEach(FileUpload::release);
        }
    }

    private static void uploadFile(int port) throws IOException {
        RequestBody file;
        try (var input = FileUploadServer.class.getResourceAsStream("/upload/hello.txt")) {
            file = RequestBody.create(input.readAllBytes(), MediaType.get("text/plain"));
        }

        var form = new MultipartBody.Builder().setType(MultipartBody.FORM).addFormDataPart("file", "hello.txt", file).build();
        var request = new Request.Builder().url("http://127.0.0.1:" + port + "/upload").post(form).build();
        try (var response = new OkHttpClient().newCall(request).execute()) {
            if (response.code() != 204) {
                throw new IOException(response.toString());
            }
        }
    }
}
