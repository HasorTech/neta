/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.codec.http.*;

/**
 * Bridge duplexer that upgrades one routed server HTTP exchange into a websocket route.
 * <p>
 * Ordinary HTTP requests keep flowing through the current route. When an inbound
 * request is recognized as a websocket upgrade request, the request is delegated
 * to {@link WebSocketServerHandshakeDuplex}. After a successful handshake the
 * active route switches to the configured websocket branch.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-24
 */
public class WebSocketServerUpgradeRouteDuplex implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private static final String                         ROUTE_STATE_STORE_KEY   = WebSocketServerUpgradeRouteDuplex.class.getName() + ".routeStateStore";
    private static final String                         RECEIVE_STAGE_QUEUE_KEY = WebSocketServerUpgradeRouteDuplex.class.getName() + ".receive";
    private static final String                         SEND_STAGE_QUEUE_KEY    = WebSocketServerUpgradeRouteDuplex.class.getName() + ".send";
    private final        WebSocketServerHandshakeDuplex delegate;
    private final        ProtoRoutingControl            routingControl;
    private final        String                         targetRoute;

    private static final class RouteState {
        private final HttpMessageParts       requestParts    = new HttpMessageParts();
        // The request head can span several messages even when the ingress queue has one slot.
        private final ProtoQueue<HttpObject> bufferedRequest = new ProtoQueue<>(-1);
        private       boolean                handshakePending;
        private       Boolean                currentRequestHandshake;
    }

    private static final class RouteStateStore {
        private final ConcurrentHashMap<PartitionKey, RouteState> states = new ConcurrentHashMap<>();
    }

    /**
     * Create a server-side route bridge with default accept-all authorization.
     * @param routingControl routing controller used to switch branches
     * @param version websocket version to negotiate
     * @param targetRoute route name to switch to after a successful handshake
     */
    public WebSocketServerUpgradeRouteDuplex(ProtoRoutingControl routingControl, WebSocketVersion version, String targetRoute) {
        this(routingControl, WebSocketSettings.of(version), targetRoute);
    }

    /**
     * Create a server-side route bridge with an explicit handshake authorizer.
     * @param routingControl routing controller used to switch branches
     * @param version websocket version to negotiate
     * @param targetRoute route name to switch to after a successful handshake
     * @param authorizer callback that accepts or rejects the request
     */
    public WebSocketServerUpgradeRouteDuplex(ProtoRoutingControl routingControl, WebSocketVersion version, String targetRoute, WebSocketHandshakeAuthorizer authorizer) {
        this(routingControl, WebSocketSettings.of(version).handshakeAuthorizer(Objects.requireNonNull(authorizer, "authorizer is null")), targetRoute);
    }

    /** Share the handshake configuration with the frame extension pipeline. */
    public WebSocketServerUpgradeRouteDuplex(ProtoRoutingControl routingControl, WebSocketSettings settings, String targetRoute) {
        this(routingControl, settings, targetRoute, null);
    }

    /** Use the context shared by the HTTP and upgraded branches of this connection or stream. */
    public WebSocketServerUpgradeRouteDuplex(ProtoRoutingControl routingControl, WebSocketSettings settings, String targetRoute, ProtoContext applicationContext) {
        this.delegate = new WebSocketServerHandshakeDuplex(settings, this, applicationContext);
        this.routingControl = Objects.requireNonNull(routingControl, "routingControl is null");
        this.targetRoute = targetRoute;
    }

    /**
     * Initialize the delegated handshake duplexer.
     */
    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
        this.delegate.onInit(name, rcvSize, sndSize, context);
        state(context);
    }

    /**
     * Forward channel activation to the delegated handshake duplexer.
     */
    @Override
    public void onActive(ProtoContext context) throws Throwable {
        this.delegate.onActive(context);
    }

    /**
     * Forward events to the delegated handshake duplexer.
     */
    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
        return this.delegate.onEvent(context, event, isRcv);
    }

    /**
     * Intercept the upgrade exchange and switch the route once websocket is ready.
     */
    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,//
            ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown,//
            ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) throws Throwable {
        if (isRcv) {
            return this.handleReceive(context, rcvUp, rcvDown);
        } else {
            return this.handleSend(context, sndUp, sndDown);
        }
    }

    private ProtoStatus handleReceive(ProtoContext context, ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown) throws Throwable {
        // Staged headers may be the only remaining input when output capacity recovers.
        if (!this.flushPendingRequest(state(context), rcvDown)) {
            return ProtoStatus.Next;
        }

        while (rcvUp.hasMore()) {
            HttpObject msg = rcvUp.peekMessage();
            if (msg == null) {
                rcvUp.takeMessage();
                continue;
            }

            // Retry a deferred buffered flush before consuming new request parts.
            RouteState pendingState = state(context, msg);
            if (!this.flushPendingRequest(pendingState, rcvDown)) {
                return ProtoStatus.Next;
            }

            if (isResetTerminalContent(msg)) {
                HttpObject ignored = rcvUp.takeMessage();
                if (ignored != null) {
                    ignored.release();
                }
                continue;
            }

            RouteState state = state(context, msg);

            if (state.currentRequestHandshake != null) {
                if (state.currentRequestHandshake) {
                    ProtoStatus status = this.forwardSingleToHandshake(context, rcvUp, RECEIVE_STAGE_QUEUE_KEY, rcvDown, true);
                    if (status != ProtoStatus.Next) {
                        if (HttpMessageParts.isRequestComplete(msg)) {
                            this.resetRequestRoutingState(state);
                        }
                        return status;
                    }

                    this.switchIfReady(context, state);
                } else {
                    // Do not take from rcvUp until rcvDown can accept one message.
                    if (!rcvDown.hasSlot()) {
                        return ProtoStatus.Next;
                    }

                    HttpObject forward = rcvUp.takeMessage();
                    if (forward != null) {
                        rcvDown.offerMessage(forward);
                    }
                }

                if (HttpMessageParts.isRequestComplete(msg)) {
                    this.resetRequestRoutingState(state);
                }

                continue;
            }

            if (!state.requestParts.isActive() && !(msg instanceof HttpRequest)) {
                if (!rcvDown.hasSlot()) {
                    return ProtoStatus.Next;
                }

                HttpObject forward = rcvUp.takeMessage();
                if (forward != null) {
                    rcvDown.offerMessage(forward);
                }
                continue;
            }

            state.bufferedRequest.offerMessage(rcvUp.takeMessage());
            state.requestParts.appendRequest(msg);

            if (!HttpMessageParts.isHeaderSectionClosed(msg)) {
                if (HttpMessageParts.isRequestComplete(msg)) {
                    if (!this.flushBufferedRequest(state, rcvDown)) {
                        return ProtoStatus.Next;
                    }
                    this.resetRequestRoutingState(state);
                }
                continue;
            }

            boolean handshakeRequest = state.requestParts.isHandshakeRequest();
            boolean requestComplete = HttpMessageParts.isRequestComplete(msg);
            if (handshakeRequest) {
                state.handshakePending = true;
                ProtoStatus status = this.forwardBufferedToHandshake(state, context, rcvDown);
                if (status != ProtoStatus.Next) {
                    this.resetRequestRoutingState(state);
                    return status;
                }
                this.switchIfReady(context, state);
            } else {
                if (!this.flushBufferedRequest(state, rcvDown)) {
                    return ProtoStatus.Next;
                }
            }

            if (requestComplete) {
                this.resetRequestRoutingState(state);
            } else {
                state.currentRequestHandshake = handshakeRequest;
                state.requestParts.reset();
            }
        }

        return ProtoStatus.Next;
    }

    private ProtoStatus handleSend(ProtoContext context, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) throws Throwable {
        while (sndUp.hasMore()) {
            HttpObject peek = sndUp.peekMessage();
            if (peek == null) {
                sndUp.takeMessage();
                continue;
            }

            RouteState state = state(context, peek);
            if (state.handshakePending) {
                ProtoStatus status = this.forwardSingleToHandshake(context, sndUp, SEND_STAGE_QUEUE_KEY, sndDown, false);
                if (status != ProtoStatus.Next) {
                    return status;
                }

                if (isResponseComplete(peek)) {
                    boolean ready = this.delegate.isHandshakeReady(context);
                    state.handshakePending = false;
                    if (ready) {
                        this.switchRoute(this.targetRoute);
                    }
                }
                continue;
            }

            // Do not take from sndUp until sndDown can accept one message.
            if (!sndDown.hasSlot()) {
                return ProtoStatus.Stop;
            }

            HttpObject msg = sndUp.takeMessage();
            if (msg != null) {
                sndDown.offerMessage(msg);
            }
        }
        return ProtoStatus.Next;
    }

    /**
     * Reset buffered route state when the upgrade flow fails.
     */
    @Override
    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) throws Throwable {
        RouteState state = state(context);
        state.handshakePending = false;
        this.resetRequestRoutingState(state);
        return this.delegate.onError(context, isRcv, e, eh);
    }

    /**
     * Clear any buffered route state when the channel closes.
     */
    @Override
    public void onClose(ProtoContext context) {
        RouteStateStore store = stateStore(context);
        SoChannel<?> channel = context.getChannel();
        if (channel != null && channel.isClose()) {
            store.states.values().forEach(this::resetRequestRoutingState);
            store.states.clear();
        } else {
            RouteState state = store.states.remove(InternalUtils.handshakePartition(context, null));
            if (state != null) {
                this.resetRequestRoutingState(state);
            }
        }
        this.delegate.onClose(context);
    }

    void authorizationFinished(ProtoContext context, boolean accepted) {
        RouteState state = state(context);
        state.handshakePending = false;
        if (accepted) {
            this.switchRoute(this.targetRoute);
        }
    }

    private void switchIfReady(ProtoContext context, RouteState state) {
        if (this.delegate.isHandshakeReady(context)) {
            state.handshakePending = false;
            this.switchRoute(this.targetRoute);
        }
    }

    private void switchRoute(String targetRoute) {
        this.routingControl.switchRouteNextTick(targetRoute);
    }

    private ProtoStatus forwardBufferedToHandshake(RouteState state, ProtoContext context, ProtoSndQueue<HttpObject> rcvDown) throws Throwable {
        while (state.bufferedRequest.hasMore()) {
            HttpObject buffered = state.bufferedRequest.takeMessage();
            ProtoStatus status = this.delegate.onReceiveMessage(context, buffered, rcvDown);
            if (status != ProtoStatus.Next) {
                return status;
            }
        }
        return ProtoStatus.Next;
    }

    private ProtoStatus forwardSingleToHandshake(ProtoContext context, ProtoRcvQueue<HttpObject> src, String stagingKey, ProtoSndQueue<HttpObject> down, boolean isRcv) throws Throwable {
        if (!down.hasSlot()) {
            return ProtoStatus.Stop;
        }

        ProtoRcvQueueView<HttpObject> stagedView = this.stageNextMessage(src, stagingKey);
        if (isRcv) {
            return this.delegate.onReceiveData(context, stagedView, down);
        } else {
            return this.delegate.onSendData(context, stagedView, down);
        }
    }

    private ProtoRcvQueueView<HttpObject> stageNextMessage(ProtoRcvQueue<HttpObject> src, String stagingKey) {
        src.drainToQueue(stagingKey, 1);
        return src.queueView(stagingKey);
    }

    private boolean flushBufferedRequest(RouteState state, ProtoSndQueue<HttpObject> rcvDown) {
        int transfer = Math.min(rcvDown.slotSize(), state.bufferedRequest.queueSize());
        if (transfer > 0) {
            rcvDown.offerMessage(state.bufferedRequest.takeMessage(transfer));
        }

        if (state.bufferedRequest.hasMore()) {
            state.currentRequestHandshake = false;
            return false;
        }
        return true;
    }

    private boolean flushPendingRequest(RouteState state, ProtoSndQueue<HttpObject> down) {
        // While the headers are incomplete, the buffered request still has no route.
        if (!Boolean.FALSE.equals(state.currentRequestHandshake) || !state.bufferedRequest.hasMore()) {
            return true;
        }
        if (!this.flushBufferedRequest(state, down)) {
            return false;
        }

        if (state.requestParts.isComplete()) {
            this.resetRequestRoutingState(state);
        } else {
            state.requestParts.reset();
        }
        return true;
    }

    private void resetRequestRoutingState(RouteState state) {
        state.bufferedRequest.clearAndRelease();
        state.requestParts.reset();
        state.currentRequestHandshake = null;
    }

    private RouteState state(ProtoContext context) {
        RouteState state = context.context(RouteState.class);
        return state != null ? state : state(context, null);
    }

    private RouteState state(ProtoContext context, HttpObject msg) {
        if (msg == null || msg.streamId() <= 0) {
            RouteState localState = context.context(RouteState.class);
            if (localState != null) {
                return localState;
            }
        }

        RouteStateStore store = stateStore(context);
        PartitionKey key = InternalUtils.handshakePartition(context, msg);
        RouteState state = store.states.get(key);
        if (state == null) {
            RouteState newState = new RouteState();
            RouteState oldState = store.states.putIfAbsent(key, newState);
            state = oldState != null ? oldState : newState;
        }
        context.context(RouteState.class, state);
        return state;
    }

    private RouteStateStore stateStore(ProtoContext context) {
        SoChannel<?> channel = context.getChannel();
        Object attr = channel != null ? channel.getAttribute(ROUTE_STATE_STORE_KEY) : null;
        if (attr instanceof RouteStateStore) {
            return (RouteStateStore) attr;
        }

        RouteStateStore store = new RouteStateStore();
        if (channel != null) {
            channel.setAttribute(ROUTE_STATE_STORE_KEY, store);
        }
        return store;
    }

    private static boolean isResponseComplete(HttpObject msg) {
        return msg instanceof LastHttpHeaders || msg instanceof LastHttpContent || isAggregateLikeResponse(msg);
    }

    private static boolean isAggregateLikeResponse(HttpObject msg) {
        return msg instanceof HttpResponse && msg instanceof HttpContent;
    }

    private static boolean isResetTerminalContent(HttpObject msg) {
        // Only a bad terminal HTTP object can represent a stream reset.
        return msg instanceof LastHttpContent && msg.isBad() &&
                // Check the reason only when the terminal object is valid.
                msg.badReason() != null && msg.badReason().startsWith("HTTP/2 stream reset:");
    }
}
