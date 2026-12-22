/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.process;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.process.*;

/** 子进程等待读取 stdin，此时仍能直接检查和结束进程。 */
public class ProcessSignalExample {
    public static void main(String[] args) throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        var address = new ProcessSocketAddress(java.toString(), "-cp", System.getProperty("java.class.path"), EchoProcess.class.getName());
        try (var neta = new NetManager()) {
            var finished = new CompletableFuture<Long>();
            neta.subscribe(PlayLoad::isInbound, message -> {
                if (message.getData() instanceof ProcessExitMessage exit) {
                    finished.complete(exit.getPid());
                } else if (message.getData() instanceof ProcessDataMessage data) {
                    data.release();
                }
            });
            var channel = (ProcessChannel) neta.connectSync(address, ctx -> {
            }, new ProcessSoConfig());
            System.out.println("alive = " + channel.signal(ProcessSignal.CHECK));
            channel.signal(ProcessSignal.KILL);
            System.out.println("exited pid = " + finished.get(5, TimeUnit.SECONDS));
        }
    }
}
