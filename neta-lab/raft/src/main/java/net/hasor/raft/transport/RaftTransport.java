/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.LengthFieldBasedFrameHandler;
import net.hasor.raft.model.RaftPeerStatus;
import net.hasor.raft.transport.model.*;
import static net.hasor.raft.model.RaftConstants.MAX_FRAME;
import static net.hasor.raft.transport.RaftProtocolCodec.require;

/** Raft RPC endpoint over Neta TCP with at most one in-flight request per peer. */
public final class RaftTransport implements AutoCloseable {
    private static final Logger                                    logger  = Logger.getLogger(RaftTransport.class);
    private final        RaftTransportConfig                       config;
    private final        Executor                                  delivery;
    private final        Map<String, RaftTransportLink>            links   = new HashMap<>();
    private final        Map<String, NetChannel>                   inbound = new HashMap<>();
    private final        Semaphore                                 accepted;
    private final        Semaphore                                 queued  = new Semaphore(128);
    private              NetManager                                manager;
    private              Function<RaftMessage, RaftRpcResponseDTO> incoming;
    private              byte[]                                    encodedIdentity;
    private              long                                      nextId;
    private volatile     boolean                                   closed;

    /**
     * Creates an endpoint and uses delivery to enqueue Neta events. The caller
     * owns the serial execution context and drives timeout checks. Call all
     * endpoint operations on that same context and close before shutting it down.
     * The executor must enqueue events even when called from its own thread.
     */
    public RaftTransport(RaftTransportConfig config, Executor delivery) {
        this.config = Objects.requireNonNull(config, "config");
        this.delivery = Objects.requireNonNull(delivery, "delivery");
        this.accepted = new Semaphore((int) Math.min(Integer.MAX_VALUE, 8L + 2L * config.peers.size()));
        config.peers.keySet().stream().filter(id -> !config.nodeId.equals(id)).forEach(id -> {
            var link = new RaftTransportLink(id, config.rpcTimeoutMillis, config.reconnectMillis, this::openConnection, this::dispatch);
            links.put(id, link);
        });
    }

    /**
     * Binds the configured address. A failed bind closes this endpoint.
     * The handler runs on the event loop and may return null to close the connection without a reply.
     */
    public void start(Function<RaftMessage, RaftRpcResponseDTO> incoming) throws IOException {
        Objects.requireNonNull(incoming, "incoming");
        if (closed || this.incoming != null) {
            throw new IllegalStateException("Raft transport has already started or closed");
        }
        NetConfig net = new NetConfig();
        net.setIoThreads(2);
        net.setTaskThreads(2);
        this.incoming = incoming;
        try {
            encodedIdentity = RaftProtocolCodec.encodeIdentity(config.clusterId, config.nodeId);
            manager = new NetManager(net);
            InetSocketAddress address = config.peers.get(config.nodeId);
            manager.bind(address, pipeline(null), tcp());
            logger.info("Raft TCP listening, cluster=" + config.clusterId + ", node=" + config.nodeId + ", address=" + address);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                close();
            } catch (IOException | RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Safe to query off-loop. Membership is fixed at construction. */
    public Map<String, RaftPeerStatus> peerStatus() {
        var result = new HashMap<String, RaftPeerStatus>();
        long window = TimeUnit.MILLISECONDS.toNanos(config.readTimeoutMillis);
        links.forEach((id, link) -> result.put(id, link.status(config.peers.get(id), window)));
        return Map.copyOf(result);
    }

    /** Checks availability for replication before constructing a request. */
    public boolean canSend(String peer, long now) {
        RaftTransportLink link = peerLink(peer);
        return !closed && incoming != null && link.available(now);
    }

    /**
     * Attempts to reserve this peer's request slot. Empty denotes a busy peer or
     * reconnect backoff. Use the logical ID of a configured remote peer.
     * The future reports one reply or failure. Cancelling the returned future
     * only cancels observation. Keep callbacks short and avoid waiting on RPCs
     * from the event loop, where handlers and pending completions run.
     */
    public Optional<Future<RaftRpcResponseDTO>> trySend(String peer, long term, RaftRequest request) {
        RaftTransportLink link = peerLink(peer);
        Objects.requireNonNull(request, "request");
        if (term <= 0 || term == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid Raft request term: " + term);
        }

        if (closed || incoming == null) {
            throw new IllegalStateException("Raft transport is not running");
        }
        if (!link.available(System.nanoTime())) {
            return Optional.empty();
        }

        long id = Math.incrementExact(nextId);
        RaftMessage message = new RaftMessage(config.clusterId, config.nodeId, id, term, request, null);
        byte[] frame;
        try {
            frame = RaftProtocolCodec.encode(message, encodedIdentity);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot encode Raft request", failure);
        }
        nextId = id;
        logRequest("queued", peer, message);
        return Optional.of(link.send(id, request.kind, frame, System.nanoTime()));
    }

    private RaftTransportLink peerLink(String peer) {
        RaftTransportLink link = links.get(peer);
        if (link == null) {
            throw new IllegalArgumentException("Unknown remote Raft peer: " + peer);
        }
        return link;
    }

    private Future<NetChannel> openConnection(RaftTransportLink link) {
        return manager.connectAsync(config.peers.get(link.peer), pipeline(link), tcp());
    }

    private TcpSoConfig tcp() {
        TcpSoConfig tcp = TcpProvider.newConfig();
        tcp.setSoNoDelay(true);
        tcp.setConnectTimeoutMs(config.rpcTimeoutMillis);
        tcp.setSoWriteTimeoutMs(config.rpcTimeoutMillis);
        tcp.setSoReadTimeoutMs(config.readTimeoutMillis);
        return tcp;
    }

    private ProtoInitializer pipeline(RaftTransportLink link) {
        return context -> {
            context.addLastDecoder(new LengthFieldBasedFrameHandler(0, ByteOrder.BIG_ENDIAN, 4, 4, 0, MAX_FRAME));
            context.addLastDecoder(new RaftTransportReceiver(this, link));
        };
    }

    private void receive(RaftTransportLink link, NetChannel channel, RaftMessage message, boolean firstInboundRequest) {
        if (closed) {
            return;
        }
        if (link != null) {
            link.receiveReply(channel, message);
            return;
        }
        if (channel.isClose() || !acceptInboundRequest(message.sender(), channel, firstInboundRequest)) {
            return;
        }
        try {
            peerLink(message.sender()).observe(true);
            logRequest("received", message.sender(), message);
            RaftRpcResponseDTO response = incoming.apply(message);
            if (response == null || response.reply().kind() != message.request().kind) {
                channel.closeNow();
            } else if (!closed) {
                RaftMessage reply = new RaftMessage(config.clusterId, config.nodeId, message.id(), response.term(), null, response.reply());
                byte[] frame = RaftProtocolCodec.encode(reply, encodedIdentity);
                writeReply(channel, frame);
            }
        } catch (IOException | RuntimeException failure) {
            if (logger.isDebugEnabled()) {
                logger.debug("Raft RPC receive failed, node=" + config.nodeId + ", peer=" + message.sender() + ", requestId=" + message.id() + ", cause=" + failure);
            }
            channel.closeNow();
        }
    }

    private void logRequest(String direction, String peer, RaftMessage message) {
        RaftRequest request = message.request();
        boolean exchangesEntries = request instanceof RaftRequest4Append append && !append.entries.isEmpty();
        boolean startsSnapshot = request instanceof RaftRequest4Snapshot snapshot && snapshot.offset == 0;
        boolean important = request.kind == RaftRpcKind.VOTE || exchangesEntries || startsSnapshot;
        if (important || logger.isDebugEnabled()) {
            String summary = "Raft RPC " + direction + " " + request.kind + ", node=" + config.nodeId + ", peer=" + peer + ", term=" + message.term() + ", requestId=" + message.id();
            if (request instanceof RaftRequest4Append append) {
                summary += ", lastIndex=" + append.lastIndex() + ", entries=" + append.entries.size();
            } else if (request instanceof RaftRequest4Snapshot snapshot) {
                summary += ", index=" + snapshot.index + ", offset=" + snapshot.offset + ", totalBytes=" + snapshot.totalSize;
            }

            if (important) {
                logger.info(summary);
            } else {
                logger.debug(summary);
            }
        }
    }

    private boolean acceptInboundRequest(String peer, NetChannel channel, boolean firstInboundRequest) {
        if (!firstInboundRequest) {
            return inbound.get(peer) == channel;
        }
        NetChannel previous = inbound.put(peer, channel);
        if (previous != null && previous != channel) {
            previous.closeNow();
        }
        return true;
    }

    private void writeReply(NetChannel channel, byte[] frame) {
        channel.sendData(frame).onFinal(result -> {
            if (result.isCancelled() || result.getCause() != null) {
                if (!dispatch(channel::closeNow)) {
                    channel.closeNow();
                }
            }
        });
    }

    /** Expires in-flight requests at now, a timestamp from System.nanoTime(). */
    public void checkTimeouts(long now) {
        if (closed) {
            return;
        }
        for (RaftTransportLink link : links.values()) {
            link.expireRequest(now);
        }
    }

    boolean admitInbound() {
        return !closed && accepted.tryAcquire();
    }

    void releaseInbound() {
        accepted.release();
    }

    boolean accepts(RaftTransportLink link, RaftMessage message) {
        String sender = message.sender();
        boolean sameCluster = config.clusterId.equals(message.clusterId());
        boolean knownRemote = !config.nodeId.equals(sender) && config.peers.containsKey(sender);
        boolean expectedDirection = link == null ? message.request() != null : message.reply() != null;
        boolean expectedPeer = link == null || link.peer.equals(sender);
        return sameCluster && knownRemote && expectedDirection && expectedPeer;
    }

    void enqueue(RaftTransportLink link, NetChannel channel, RaftMessage message, boolean firstInboundRequest) throws IOException {
        require(queued.tryAcquire(), "Raft input queue is full");
        if (!dispatch(() -> {
            try {
                receive(link, channel, message, firstInboundRequest);
            } finally {
                queued.release();
            }
        })) {
            queued.release();
            channel.closeNow();
        }
    }

    void notifyChannelClosed(RaftTransportLink link, String peer, NetChannel channel) {
        dispatch(() -> {
            if (link != null) {
                link.channelClosed(channel);
            } else if (peer != null) {
                inbound.remove(peer, channel);
            }
        });
    }

    private boolean dispatch(Runnable action) {
        if (closed) {
            return false;
        }
        try {
            delivery.execute(action);
            return true;
        } catch (RejectedExecutionException rejected) {
            return false;
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            for (RaftTransportLink link : links.values()) {
                link.close();
            }
        } finally {
            inbound.clear();
            if (manager != null) {
                manager.shutdown();
            }
        }
    }
}
