/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.neta.codec.http.AbstractHttpObject;

/**
 * Ordered inbound notification for the HTTP/2 default partition. It follows the final
 * content of one stream and owns no body, flow-control credit or network frame.
 */
public final class Http2StreamEnd extends AbstractHttpObject<Http2StreamEnd> {
    Http2StreamEnd(long streamId) {
        this.streamId(streamId);
    }

    @Override
    protected Http2StreamEnd self() {
        return this;
    }

    @Override
    public void release() {
        // No owned resources.
    }
}
