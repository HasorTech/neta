/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.transport.RaftProtocolCodec;
import net.hasor.raft.transport.model.RaftMessage;
import net.hasor.raft.transport.model.RaftRequest;
import static net.hasor.raft.RaftTestCluster.NODE_2;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RaftTestRpcClient implements AutoCloseable {
    final Socket          socket = new Socket();
    final String          cluster;
    final String          sender;
    final DataInputStream in;
    long correlation;

    RaftTestRpcClient(String cluster, InetSocketAddress address) throws IOException {
        this(cluster, address, NODE_2);
    }

    RaftTestRpcClient(String cluster, InetSocketAddress address, String sender) throws IOException {
        this.cluster = cluster;
        this.sender = sender;
        socket.connect(address, 2000);
        socket.setSoTimeout(3000);
        in = new DataInputStream(socket.getInputStream());
    }

    RaftMessage request(long term, RaftRequest request) throws IOException {
        byte[] wire = RaftProtocolCodec.encode(new RaftMessage(cluster, sender, ++correlation, term, request, null));
        socket.getOutputStream().write(wire);
        int length = in.readInt();
        assertTrue(length > 0 && length <= RaftConstants.MAX_FRAME);
        RaftMessage response = RaftProtocolCodec.decode(in.readNBytes(length));
        assertEquals(correlation, response.id());
        assertEquals(request.kind, response.reply().kind());
        return response;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
