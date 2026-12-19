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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Predicate;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetChannel;
import net.hasor.raft.model.RaftPeerStatus;
import net.hasor.raft.transport.model.RaftMessage;
import net.hasor.raft.transport.model.RaftRpcKind;
import net.hasor.raft.transport.model.RaftRpcResponseDTO;

/** Manages one peer's outbound connection and request slot on the transport event loop. */
final class RaftTransportLink {
    final         String                                          peer;
    private final long                                            rpcTimeoutNanos;
    private final long                                            reconnectNanos;
    private final Function<RaftTransportLink, Future<NetChannel>> openConnection;
    private final Predicate<Runnable>                             dispatch;
    private       NetChannel                                      channel;
    private       Future<NetChannel>                              connect;
    private       boolean                                         backoff;
    private       long                                            retryAt;
    // Outgoing request IDs are positive. Zero marks a free slot.
    private       long                                            requestId;
    private       RaftRpcKind                                     requestKind;
    private       byte[]                                          requestFrame;
    private       Future<RaftRpcResponseDTO>                      requestResult;
    private       long                                            requestDeadline;

    private long    observedAt;
    private long    lastContact;
    private long    lastFailure;
    private Boolean reachable;

    synchronized void observe(boolean success) {
        observedAt = System.nanoTime();
        reachable = success;
        if (success) {
            lastContact = System.currentTimeMillis();
        } else {
            lastFailure = System.currentTimeMillis();
        }
    }

    synchronized RaftPeerStatus status(InetSocketAddress address, long window) {
        Boolean recent = System.nanoTime() - observedAt < window ? reachable : null;
        return new RaftPeerStatus(address, recent, lastContact, lastFailure);
    }

    public RaftTransportLink(String peer, int rpcTimeoutMillis, int reconnectMillis, Function<RaftTransportLink, Future<NetChannel>> openConnection, Predicate<Runnable> dispatch) {
        this.peer = peer;
        this.rpcTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(rpcTimeoutMillis);
        this.reconnectNanos = TimeUnit.MILLISECONDS.toNanos(reconnectMillis);
        this.openConnection = openConnection;
        this.dispatch = dispatch;
    }

    public boolean available(long now) {
        boolean backoffElapsed = !backoff || now - retryAt >= 0;
        return requestId == 0 && backoffElapsed;
    }

    public Future<RaftRpcResponseDTO> send(long id, RaftRpcKind kind, byte[] frame, long now) {
        Future<RaftRpcResponseDTO> result = new BasicFuture<>();
        backoff = false;
        requestId = id;
        requestKind = kind;
        requestFrame = frame;
        requestDeadline = now + rpcTimeoutNanos;
        requestResult = result;
        try {
            if (channel != null && !channel.isClose()) {
                writeRequest(channel);
            } else {
                channel = null;
                connect(id);
            }
        } catch (RuntimeException failure) {
            disconnect(failure, System.nanoTime());
        }
        // The observer may stop waiting independently of the in-flight RPC.
        Future<RaftRpcResponseDTO> observer = new BasicFuture<>();
        result.onCompleted(completed -> observer.completed(completed.getResult()));
        result.onFailed(failed -> observer.failed(failed.getCause()));
        return observer;
    }

    private void connect(long id) {
        Future<NetChannel> opening = openConnection.apply(this);
        connect = opening;
        opening.onFinal(result -> {
            Throwable cause = result.getCause();
            NetChannel opened = cause == null && !result.isCancelled() ? result.getResult() : null;
            boolean accepted = dispatch.test(() -> connected(opening, id, opened, cause));
            if (!accepted && opened != null) {
                opened.closeNow();
            }
        });
    }

    private void connected(Future<NetChannel> opening, long id, NetChannel opened, Throwable cause) {
        boolean currentAttempt = connect == opening && ownsRequest(id);
        if (!currentAttempt) {
            if (opened != null) {
                opened.closeNow();
            }
            return;
        }
        connect = null;
        long now = System.nanoTime();
        if (opened == null || opened.isClose()) {
            disconnect(new IOException("Cannot connect to Raft peer " + peer, cause), now);
            return;
        }
        channel = opened;
        if (!expireRequest(now)) {
            writeRequest(opened);
        }
    }

    private void writeRequest(NetChannel target) {
        byte[] frame = requestFrame;
        requestFrame = null;
        try {
            target.sendData(frame).onFinal(result -> {
                if (result.isCancelled() || result.getCause() != null) {
                    IOException failure = new IOException("Raft TCP write failed", result.getCause());
                    if (!dispatch.test(() -> writeFailed(target, failure))) {
                        target.closeNow();
                    }
                }
            });
        } catch (RuntimeException failure) {
            writeFailed(target, new IOException("Raft TCP write failed", failure));
        }
    }

    private void writeFailed(NetChannel target, IOException failure) {
        if (channel == target) {
            disconnect(failure, System.nanoTime());
        } else {
            target.closeNow();
        }
    }

    public void receiveReply(NetChannel source, RaftMessage message) {
        boolean matchingReply = channel == source && ownsRequest(message.id()) && requestKind == message.reply().kind();
        if (matchingReply && !expireRequest(System.nanoTime())) {
            Future<RaftRpcResponseDTO> result = finishRequest();
            observe(true);
            result.completed(new RaftRpcResponseDTO(message.term(), message.reply()));
        }
    }

    private boolean ownsRequest(long id) {
        return requestId != 0 && requestId == id;
    }

    public boolean expireRequest(long now) {
        boolean expired = requestId != 0 && now - requestDeadline >= 0;
        if (expired) {
            disconnect(new TimeoutException("Raft RPC to " + peer + " timed out"), now);
        }
        return expired;
    }

    public void channelClosed(NetChannel source) {
        if (channel == source) {
            disconnect(new IOException("Raft connection to " + peer + " closed"), System.nanoTime());
        }
    }

    public void close() {
        disconnect(new IOException("Raft transport is closed"), System.nanoTime());
    }

    private void disconnect(Throwable failure, long now) {
        Future<RaftRpcResponseDTO> result = finishRequest();
        retryAt = now + reconnectNanos;
        backoff = true;
        Future<NetChannel> opening = connect;
        connect = null;
        NetChannel current = channel;
        channel = null;
        if (opening != null) {
            opening.cancel(true);
        }
        if (current != null) {
            current.closeNow();
        }
        if (result != null) {
            observe(false);
            result.failed(failure);
        }
    }

    private Future<RaftRpcResponseDTO> finishRequest() {
        Future<RaftRpcResponseDTO> result = requestResult;
        requestId = 0;
        requestKind = null;
        requestFrame = null;
        requestResult = null;
        requestDeadline = 0;
        return result;
    }
}
