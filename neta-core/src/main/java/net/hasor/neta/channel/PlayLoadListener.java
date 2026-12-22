/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * Callback invoked when a {@link PlayLoad} event is published on the channel event bus.
 * <p>Instances can be registered through {@link SoChannel#subscribe}, which returns a
 * {@link SubscribeHolder} that can later be used to unsubscribe. Filters and listeners run asynchronously on workers.
 * Each channel delivers messages and events serially. Different channels can invoke
 * the same listener concurrently. Protocol state changes belong in the pipeline.</p>
 * <p>Listeners attached to real network channels usually only observe inbound {@link PlayLoad}
 * events because outbound data has already been sent to the remote peer and is not fed back as a
 * local event.</p>
 * <p>For virtual pipelines, the listener may receive both inbound and outbound payloads.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 * @see PlayLoad
 * @see SoChannel#subscribe
 * @see SoContext#subscribeEvent
 */
@FunctionalInterface
public interface PlayLoadListener extends java.util.EventListener {
    /** Called when a {@link PlayLoad} event is published. */
    void onEvent(PlayLoad data);
}
