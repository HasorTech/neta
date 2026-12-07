/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import net.hasor.raft.model.RaftRole;
import static net.hasor.raft.RaftTcpTest.await;

final class RaftTestCluster implements AutoCloseable {
    static final         String       NODE_1 = "node-a";
    static final         String       NODE_2 = "node-b";
    static final         String       NODE_3 = "node-c";
    static final         String       NODE_4 = "node-d";
    static final         String       NODE_5 = "node-e";
    private static final List<String> IDS    = List.of(NODE_1, NODE_2, NODE_3, NODE_4, NODE_5);

    final Map<String, RaftConfig>      configs  = new LinkedHashMap<>();
    final Map<String, RaftNode>        nodes    = new LinkedHashMap<>();
    final Map<String, RaftTestMachine> machines = new LinkedHashMap<>();

    RaftTestCluster(Path directory, int size) throws IOException {
        this(directory, IDS.subList(0, size));
    }

    RaftTestCluster(Path directory, List<String> nodeIds) throws IOException {
        this(directory, nodeIds, "127.0.0.1");
    }

    RaftTestCluster(Path directory, List<String> nodeIds, String host) throws IOException {
        String group = "console-tcp-集群";
        Map<String, InetSocketAddress> endpoints = new LinkedHashMap<>();
        List<ServerSocket> reserved = new ArrayList<>();
        try {
            for (String id : nodeIds) {
                ServerSocket socket = new ServerSocket();
                reserved.add(socket);
                socket.bind(new InetSocketAddress(host, 0));
                endpoints.put(id, (InetSocketAddress) socket.getLocalSocketAddress());
            }
        } finally {
            for (ServerSocket socket : reserved) {
                socket.close();
            }
        }
        for (int index = 0; index < nodeIds.size(); index++) {
            String id = nodeIds.get(index);
            RaftConfig config = new RaftConfig(group, id, directory.resolve("node-" + index)).voters(endpoints).heartbeatMillis(100).electionTimeoutMillis(850, 1500).rpcTimeoutMillis(450).reconnectMillis(75);
            configs.put(config.nodeId(), config);
        }
    }

    void startAll() throws IOException {
        for (String id : configs.keySet()) {
            start(id);
        }
    }

    void start(String id) throws IOException {
        RaftTestMachine machine = new RaftTestMachine();
        nodes.put(id, configs.get(id).commandHandler(machine).onLeadership(machine::onLeadership).onApplied(machine::afterApplied).build());
        machines.put(id, machine);
    }

    void stop(String id) throws IOException {
        RaftNode node = nodes.remove(id);
        if (node != null) {
            node.close();
        }
    }

    String leader() throws InterruptedException {
        return await(() -> {
            List<String> leaders = nodes.entrySet().stream().filter(node -> node.getValue().leadership().role() == RaftRole.LEADER).map(Map.Entry::getKey).toList();
            return leaders.size() == 1 ? leaders.get(0) : null;
        });
    }

    long submit(String leader, byte[] value) throws Exception {
        return nodes.get(leader).submit(value).get(8, TimeUnit.SECONDS);
    }

    void awaitApplied(long index, String... voters) throws InterruptedException {
        await(() -> Arrays.stream(voters).allMatch(id -> machines.get(id).eventIndices().contains(index)) ? true : null);
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        for (String id : List.copyOf(nodes.keySet())) {
            try {
                stop(id);
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
