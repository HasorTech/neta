/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.example;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.raft.RaftConfig;
import net.hasor.raft.RaftNode;
import net.hasor.raft.model.RaftRole;

public final class SingleNodeExample {
    private SingleNodeExample() {
    }

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9191;
        Path directory = Path.of(args.length > 1 ? args[1] : "build/raft-example-logical-id");
        String nodeId = args.length > 2 ? args[2] : "node-a";
        LastValueCommandHandler commandHandler = new LastValueCommandHandler();
        CountDownLatch elected = new CountDownLatch(1);
        AtomicLong applied = new AtomicLong();
        RaftConfig config = new RaftConfig("71884043-b1f7-4cad-bfab-f41a505cd21a", nodeId, directory).localAddress(new InetSocketAddress("127.0.0.1", port)).commandHandler(commandHandler).onLeadership(leadership -> {
            if (leadership.role() == RaftRole.LEADER) {
                elected.countDown();
            }
        }).onApplied(event -> applied.set(event.index()));

        try (RaftNode node = config.build()) {
            if (!elected.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Raft election timed out");
            }
            long index = node.submit("hello raft".getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
            long snapshot = node.takeSnapshot().get(5, TimeUnit.SECONDS);
            System.out.printf("committed=%d applied=%d snapshot=%d value=%s%n", index, applied.get(), snapshot, new String(commandHandler.value(), StandardCharsets.UTF_8));
        }
    }

}
