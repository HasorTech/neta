/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
/**
 * Internal lifecycle state of one channel's TLS session.
 * <p>{@link SslHandle} maintains this handshake state independently of the requested transfer
 * mode and resource lifetime represented by {@link SslStateEnum}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-12-19
 * @see SslHandle
 */
enum SslHandshakeStatus {

    NotHandshaking,
    Initial,
    Renegotiating,
    /** TLS 1.3 post-handshake work leaves the negotiated session ready. */
    Finish,
    /** The TLS session has ended, including failure or disposal. */
    Closed;

    public boolean isHandshaking() {
        return this == Initial || this == Renegotiating;
    }
}
