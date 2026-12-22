/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * Handle for one message or event subscription, either on a channel or in the global context.
 * <p>Closing the channel detaches its subscriptions and allows accepted notifications to finish.
 * Calling {@link #unSubscribe()} explicitly also discards pending notifications for this registration.
 * Other registrations of the same listener remain independent.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2025-09-24
 * @see SoChannel#subscribe
 */
public interface SubscribeHolder {
    /**
     * Cancel the subscription associated with the channel or event.
     * A callback already in progress can finish.
     */
    void unSubscribe();
}
