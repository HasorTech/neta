/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.stdio;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.stdio.ProcessSignal;
import net.hasor.neta.channel.transport.stdio.StdioChannel;
import net.hasor.neta.channel.transport.stdio.StdioExitEvent;
import net.hasor.neta.channel.transport.stdio.StdioSoConfig;

/** 子进程等待读取 stdin，此时仍能直接检查和结束进程。 */
public class StdioSignalExample {
    public static void main(String[] args) throws Exception {
        var config = new StdioSoConfig();
        var address = StdioExample.echoScript(config);
        try (var neta = new NetManager()) {
            var finished = new CompletableFuture<Long>();
            neta.subscribeEvent(PlayLoad::isEvent, message -> {
                if (message.getEvent().getData() instanceof StdioExitEvent exit) {
                    finished.complete(exit.getPid());
                }
            });
            var channel = (StdioChannel) neta.connectSync(address, ctx -> {
            }, config);
            System.out.println("alive = " + channel.signal(ProcessSignal.CHECK));
            channel.signal(ProcessSignal.KILL);
            System.out.println("exited pid = " + finished.get(5, TimeUnit.SECONDS));
        }
    }
}
