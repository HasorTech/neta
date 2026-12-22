/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.process;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.process.*;

/**
 * <pre>{@code
 * STDIN  -> child -> STDOUT  echo:ping
 *                 -> STDERR  done
 *                 -> EXIT    0
 * }</pre>
 */
public class ProcessStdioExample {
    public static void main(String[] args) throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        var address = new ProcessSocketAddress(java.toString(), "-cp", System.getProperty("java.class.path"), EchoProcess.class.getName());
        try (var neta = new NetManager()) {
            // 一行文本可能跨多个分片，示例中每路只有一行，在 EXIT 时统一打印。
            var stdout = new ByteArrayOutputStream();
            var stderr = new ByteArrayOutputStream();
            neta.subscribe(PlayLoad::isInbound, message -> {
                if (message.getData() instanceof ProcessDataMessage data) {
                    try {
                        var output = data.getType() == ProcessMessageType.STDOUT ? stdout : stderr;
                        output.writeBytes(data.content().asByteArray());
                    } finally {
                        data.release();
                    }
                } else if (message.getData() instanceof ProcessExitMessage exit) {
                    System.out.print("STDOUT " + stdout.toString(StandardCharsets.UTF_8));
                    System.out.print("STDERR " + stderr.toString(StandardCharsets.UTF_8));
                    System.out.println("EXIT " + exit.getExitCode());
                }
            });
            var channel = neta.connectSync(address, ctx -> {
            }, new ProcessSoConfig());
            var stdin = new ProcessDataMessage(ByteBuf.wrap("ping\n".getBytes(StandardCharsets.UTF_8)));
            channel.sendData(stdin).get(5, TimeUnit.SECONDS);
            channel.close().get(10, TimeUnit.SECONDS);
        }
    }
}
