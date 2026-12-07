/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
/**
 * Network event used to switch the HTTP/1.x codec into or out of transparent mode.
 * <p>
 * When transparent mode is enabled, inbound {@code ByteBuf} instances are wrapped as {@code HttpByteBuf}
 * and forwarded directly without HTTP parsing. Outbound {@code HttpByteBuf} instances are also written as
 * raw bytes without HTTP encoding.
 * <p>
 * A paired request encoder and response decoder retain HTTP/1.1 CONNECT admission state across
 * rejected mode changes. Before a complete successful response, enabling transparent mode requires a complete
 * CONNECT request carrying an explicit {@code Connection: close} option. This permits caller-chosen
 * optimistic forwarding without implicitly changing the request.
 * Resetting an unconfirmed CONNECT to HTTP mode is rejected so that pending responses and the close
 * policy cannot be discarded. Generic pass-through and standalone handlers remain caller-controlled;
 * negotiation outside the paired codec is the caller's responsibility.
 * <p>An accepted switch abandons incomplete HTTP parsing and aggregation. Already consumed HTTP
 * bytes are not replayed. Decoded fragments of an abandoned incomplete message are released by
 * the aggregator even if they were queued before the switch. Complete decoded messages are
 * preserved, including messages whose terminal part is still queued. Unparsed input is handled
 * in the selected mode, and objects already delivered to the application remain owned by it.
 * An application choosing an early switch is responsible for interpreting subsequent response bytes.
 * <p>Rejected switches are reported through the normal event error path without resetting the
 * HTTP handlers' pending message state. This does not suppress the error or prevent an application
 * error handler from choosing to close the connection.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-12
 */
public final class HttpThroughEvent extends AbstractHttpEvent {
    private final boolean enabled;

    /**
     * Create a transparent-mode toggle event.
     * @param enabled whether transparent mode should be enabled
     */
    public HttpThroughEvent(boolean enabled) {
        this(enabled, 0L);
    }

    /**
     * Create a transparent-mode toggle event with an explicit stream identifier.
     * @param enabled whether transparent mode should be enabled
     * @param streamId stream identifier to preserve during transparent pass-through
     */
    public HttpThroughEvent(boolean enabled, long streamId) {
        this.enabled = enabled;
        super.streamId(streamId);
    }

    /**
     * Return whether this event enables transparent mode.
     * @return whether transparent mode is enabled
     */
    public boolean isEnabled() {
        return this.enabled;
    }

    @Override
    public String toString() {
        return "HttpThroughEvent{" + (this.enabled ? "enabled" : "disabled") + '}';
    }
}
