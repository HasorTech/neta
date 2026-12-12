/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * Message, pipeline event, or error published by a {@link SoChannel}.
 * <p>Every piece of data flowing through the protocol pipeline, regardless of direction, is first
 * wrapped as a {@code PlayLoad} and then dispatched to registered {@link PlayLoadListener}
 * instances. Real network-backed {@link SoChannel} implementations usually expose only inbound
 * data to listeners; outbound data sent to the remote peer normally does not loop back as a local
 * event.</p>
 * <p>For virtual pipelines or in-memory interconnect scenarios, data from both directions may be
 * wrapped and published as {@code PlayLoad} instances.</p>
 * <p>A successful payload carries either message data accessible through {@link #getData()}
 * or a pipeline event accessible through {@link #getEvent()}. A failed payload carries the
 * error accessible through {@link #getError()}.</p>
 * <h3>Direction</h3>
 * <ul>
 *   <li>{@link #isInbound()} - data or errors coming from the remote peer (receive direction).</li>
 *   <li>{@link #isOutbound()} - data or errors produced by the local application (send direction).</li>
 * </ul>
 * <p>Instances are created through {@link PlayLoadObject#of} for success or
 * {@link PlayLoadObject#ofError} for failure. Pipeline events are delivered by
 * {@link PlayLoadObject#ofEvent}.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 * @see PlayLoadListener
 * @see SoChannel#subscribe
 */
public interface PlayLoad {
    /**
     * Return the source channel that owns this payload.
     * @return source SoChannel instance
     */
    SoChannel<?> getSource();

    /** Return whether this payload was published as a pipeline event. */
    default boolean isEvent() {
        return this.getEvent() != null;
    }

    /** Return the pipeline event, or {@code null} for a message or error. */
    default SoEvent getEvent() {
        return null;
    }

    /**
     * Return the message data carried by this payload. Use {@link #getEvent()} for pipeline events.
     * <p>Objects received through message notifications are still owned by the pipeline, which
     * usually means listeners do not need to release them.</p>
     * <p>If a listener needs to keep using a reference-counted object such as {@code ByteBuf} after
     * the callback returns, it should retain or copy the object inside the callback first.</p>
     * @return the message data, or {@code null} for an event or error
     */
    Object getData();

    /**
     * Return the error associated with this payload, if any.
     * @return the Throwable error object, or {@code null} when the operation succeeded
     */
    Throwable getError();

    /**
     * Return whether this payload represents a successful operation.
     * @return {@code true} when no error is present, otherwise {@code false}
     */
    boolean isSuccess();

    /**
     * Return whether this payload belongs to the inbound, receive direction.
     * @return {@code true} for inbound payloads, otherwise {@code false}
     */
    boolean isInbound();

    /**
     * Return whether this payload belongs to the outbound, send direction.
     * @return {@code true} for outbound payloads, otherwise {@code false}
     */
    boolean isOutbound();
}
