/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import net.hasor.neta.channel.SoEventData;

/** Common type for events published by the TLS or DTLS layer. */
public abstract class SslEvent implements SoEventData {
    private final SslContext context;

    protected SslEvent(SslContext context) {
        this.context = context;
    }

    /** Return the SSL context associated with this event. */
    public final SslContext context() {
        return this.context;
    }
}
