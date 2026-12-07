/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;

/** Two test-only prefix extensions whose transformations do not commute. */
public final class OrderedTestExtension implements WebSocketExtension {
    private final byte prefix;

    public OrderedTestExtension(char prefix) {
        this.prefix = (byte) prefix;
    }

    @Override
    public String extensionName() {
        return "x-test-prefix-" + (char) this.prefix;
    }

    @Override
    public String selectServerExtensions(WebSocketHandshakeRequest request, String proposed) {
        if (!StringUtils.equals(extensionName(), request.requestedExtensions()) || !StringUtils.equals(extensionName(), proposed)) {
            throw new IllegalArgumentException("unexpected test extension negotiation");
        }
        return proposed;
    }

    @Override
    public void validateClientExtensions(WebSocketVersion version, String requested, String negotiated) {
        if (!StringUtils.equals(extensionName(), requested) || !StringUtils.equals(extensionName(), negotiated)) {
            throw new IllegalArgumentException("unexpected test extension negotiation");
        }
    }

    @Override
    public WebSocketExtensionResult parseNegotiatedExtension(String header) {
        return StringUtils.equals(extensionName(), header) ? new WebSocketExtensionResult(header) : null;
    }

    @Override
    public WebSocketExtensionRuntime createRuntimeExtension(WebSocketExtensionResult result) {
        return new WebSocketExtensionRuntime() {
            @Override
            public WebSocketExtensionResult negotiatedExtension() {
                return result;
            }

            @Override
            public boolean handlesInboundFrame(WebSocketFrame frame) {
                return prefix == 'A' ? frame.isRsv2() : frame.isRsv3();
            }

            @Override
            public boolean handlesOutboundFrame(WebSocketFrame frame) {
                return handlesInboundFrame(frame);
            }

            @Override
            public WebSocketFrame encodeFrame(ProtoContext context, WebSocketFrame frame) {
                return transform(frame, false);
            }

            @Override
            public WebSocketFrame decodeFrame(ProtoContext context, WebSocketFrame frame) {
                return transform(frame, true);
            }
        };
    }

    private WebSocketFrame transform(WebSocketFrame frame, boolean decode) {
        if (frame.opcode() != WebSocketOpcode.BINARY) {
            return frame;
        }

        ByteBuf content = frame.content();
        int length = content.readableBytes();
        if (decode && (length == 0 || content.getByte(0) != this.prefix)) {
            throw new IllegalStateException("wrong extension decode order: " + (char) this.prefix);
        }

        byte[] bytes = new byte[length + (decode ? -1 : 1)];
        if (decode) {
            content.getBytes(1, bytes);
        } else {
            bytes[0] = this.prefix;
            content.getBytes(0, bytes, 1, length);
        }

        WebSocketFrame result = WebSocketFrame.create(frame.opcode(), frame.isFinalFragment(), frame.isRsv1(), this.prefix == 'A' ? !decode : frame.isRsv2(), this.prefix == 'B' ? !decode : frame.isRsv3(), frame.isMasked(), frame.maskingKey(), ByteBuf.wrap(bytes));
        result.streamId(frame.streamId());
        return result;
    }
}
