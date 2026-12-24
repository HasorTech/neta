/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.stdio;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.SystemUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.stdio.StdioErrorChannel;
import net.hasor.neta.channel.transport.stdio.StdioExitEvent;
import net.hasor.neta.channel.transport.stdio.StdioSoConfig;
import net.hasor.neta.channel.transport.stdio.StdioSocketAddress;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDecoder;

/**
 * <pre>{@code
 * STDIN  -> child -> STDOUT  echo:ping
 *                 -> STDERR  done
 *                 -> EXIT    0
 * }</pre>
 */
public class StdioExample {
    public static void main(String[] args) throws Exception {
        var config = new StdioSoConfig();
        var address = echoScript(config);
        try (var neta = new NetManager()) {
            ProtoInitializer lines = ctx -> {
                ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
                ctx.addLastDecoder("text", new StringDecoder(StandardCharsets.UTF_8));
            };

            config.setStderrInitializer(lines);
            neta.subscribe(PlayLoad::isInbound, message -> {
                String source = message.getSource() instanceof StdioErrorChannel ? "STDERR" : "STDOUT";
                System.out.println(source + " " + message.getData());
            });

            neta.subscribeEvent(PlayLoad::isEvent, message -> {
                if (message.getEvent().getData() instanceof StdioExitEvent exit) {
                    System.out.println("EXIT " + exit.getExitCode());
                }
            });

            var channel = neta.connectSync(address, lines, config);
            var stdin = ByteBuf.wrap(("ping" + System.lineSeparator()).getBytes(StandardCharsets.UTF_8));
            channel.sendData(stdin).get(5, TimeUnit.SECONDS);
            channel.close().get(10, TimeUnit.SECONDS);
        }
    }

    static StdioSocketAddress echoScript(StdioSoConfig config) throws Exception {
        boolean windows = SystemUtils.isWindows();
        String script = windows ? "echo.cmd" : "echo.sh";
        var resource = StdioExample.class.getResource("/stdio/" + script);
        if (resource == null || !"file".equals(resource.getProtocol())) {
            throw new IllegalStateException("请从 IDE 或 Gradle 运行示例，确保脚本位于本地资源目录中。");
        }

        config.setWorkingDirectory(Path.of(resource.toURI()).getParent().toFile());
        return windows ? new StdioSocketAddress("cmd.exe", "/d", "/c", script) : new StdioSocketAddress("/bin/sh", script);
    }
}
