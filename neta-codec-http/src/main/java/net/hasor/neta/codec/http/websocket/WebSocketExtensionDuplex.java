/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.List;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Duplex layer that applies negotiated runtime websocket extensions.
 * <p>
 * Outbound frames are encoded in negotiated extension order; inbound frames
 * are decoded in reverse order. RSV usage is validated against the negotiated
 * extension set after encoding.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-07
 */
public class WebSocketExtensionDuplex implements ProtoDuplex<WebSocketFrame, WebSocketFrame, WebSocketFrame, WebSocketFrame> {
    private boolean inputClosing;

    private WebSocketFrame pendingInbound;
    private WebSocketFrame pendingOutbound;

    /**
     * Defer input close until all transformed inbound frames have been forwarded.
     * @param context protocol context for the current channel
     * @param event propagated event
     * @param isRcv whether the event travels on the receive side
     * @return whether to propagate the event immediately
     */
    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
        if (isRcv && event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputClosing = true;
            return false;
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,                        //
            ProtoRcvQueue<WebSocketFrame> rcvUp, ProtoSndQueue<WebSocketFrame> rcvDown,     //
            ProtoRcvQueue<WebSocketFrame> sndUp, ProtoSndQueue<WebSocketFrame> sndDown) throws Throwable {
        if (!isRcv) {
            return this.process(context, sndUp, sndDown, false);
        }

        if (!this.inputClosing) {
            return this.process(context, rcvUp, rcvDown, true);
        }

        this.process(context, rcvUp, rcvDown, true);
        if (!rcvUp.hasMore() && this.pendingInbound == null) {
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        }
        return ProtoStatus.Next;
    }

    /**
     * Reset runtime extension state after an error.
     * @param context protocol context for the current channel
     * @param isRcv whether the failure happened on the receive side
     * @param e failure cause
     * @param eh exception holder passed by the pipeline
     * @return always {@link ProtoStatus#Next}
     * @throws Throwable never emitted by this implementation directly
     */
    @Override
    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) throws Throwable {
        try {
            this.releasePending();
        } finally {
            this.resetRuntimeExtensions(context, false);
        }
        return ProtoStatus.Next;
    }

    /**
     * Close all runtime extensions and release their state.
     * @param context protocol context for the current channel
     */
    @Override
    public void onClose(ProtoContext context) {
        try {
            this.releasePending();
        } finally {
            this.resetRuntimeExtensions(context, true);
        }
    }

    private ProtoStatus process(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<WebSocketFrame> dst, boolean inbound) {
        WebSocketFrame pending = inbound ? this.pendingInbound : this.pendingOutbound;
        if (pending != null) {
            if (!dst.hasSlot() || !dst.offerMessage(pending)) {
                return ProtoStatus.Next;
            }
            if (inbound) {
                this.pendingInbound = null;
            } else {
                this.pendingOutbound = null;
            }
        }

        while (src.hasMore() && dst.hasSlot()) {
            WebSocketFrame frame = src.takeMessage();
            if (frame == null) {
                continue;
            }

            WebSocketFrame current = this.applyExtensions(context, frame, inbound);
            boolean owned = true;

            try {
                if (!dst.offerMessage(current)) {
                    // Stateful compression cannot be repeated after a shared-slot reservation.
                    if (inbound) {
                        this.pendingInbound = current;
                    } else {
                        this.pendingOutbound = current;
                    }
                    owned = false;
                    return ProtoStatus.Next;
                }
                owned = false;
            } finally {
                if (owned) {
                    current.release();
                }
            }
        }

        return ProtoStatus.Next;
    }

    private WebSocketFrame applyExtensions(ProtoContext context, WebSocketFrame frame, boolean inbound) {
        WebSocketFrame current = frame;
        try {
            List<WebSocketExtensionRuntime> runtimeExtensions = WebSocketUtils.runtimeExtensions(context);
            for (int offset = 0; offset < runtimeExtensions.size(); offset++) {
                int index = inbound ? runtimeExtensions.size() - 1 - offset : offset;
                WebSocketExtensionRuntime runtimeExtension = runtimeExtensions.get(index);
                if (inbound && !runtimeExtension.handlesInboundFrame(current)) {
                    continue;
                }

                WebSocketFrame next = inbound ? runtimeExtension.decodeFrame(context, current) : runtimeExtension.encodeFrame(context, current);
                if (next == null) {
                    throw new IllegalStateException("WebSocket extension returned a null frame");
                }

                if (next != current) {
                    WebSocketFrame previous = current;
                    current = next;
                    if (!inbound) {
                        InternalUtils.replaceTerminalFrame(context, previous, current);
                    }
                    previous.release();
                }
            }

            if (inbound) {
                if (current.isRsv1() || current.isRsv2() || current.isRsv3()) {
                    throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "RSV bits require a negotiated websocket extension.");
                }
            } else {
                this.validateNegotiatedRsv(current, runtimeExtensions);
            }
            return current;
        } catch (RuntimeException | Error failure) {
            if (!inbound) {
                InternalUtils.replaceTerminalFrame(context, current, null);
            }
            current.release();
            throw failure;
        }
    }

    private void releasePending() {
        WebSocketFrame inbound = this.pendingInbound;
        WebSocketFrame outbound = this.pendingOutbound;
        this.pendingInbound = null;
        this.pendingOutbound = null;

        try {
            if (inbound != null) {
                inbound.release();
            }
        } finally {
            if (outbound != null) {
                outbound.release();
            }
        }
    }

    private void validateNegotiatedRsv(WebSocketFrame frame, List<WebSocketExtensionRuntime> runtimeExtensions) {
        if (!frame.isRsv1() && !frame.isRsv2() && !frame.isRsv3()) {
            return;
        }

        for (WebSocketExtensionRuntime runtimeExtension : runtimeExtensions) {
            if (runtimeExtension.handlesOutboundFrame(frame)) {
                return;
            }
        }

        throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "RSV bits require a negotiated websocket extension.");
    }

    private void resetRuntimeExtensions(ProtoContext context, boolean close) {
        for (WebSocketExtensionRuntime runtimeExtension : WebSocketUtils.runtimeExtensions(context)) {
            if (close) {
                runtimeExtension.close();
            } else {
                runtimeExtension.reset();
            }
        }
    }
}
