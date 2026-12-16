/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;

/**
 * Reports the remote peer's TLS {@code close_notify} alert on the receive path.
 * <p>TLS input has ended and {@link SslContext#isReady()} returns {@code false}.
 * Output and transport closure are separate. For example, a TLS 1.3 peer can
 * still send its response after receiving the alert.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-06
 */
public final class SslCloseNotifyEvent extends SslEvent {
    public SslCloseNotifyEvent(SslContext context) {
        super(context);
    }

    @Override
    public String toString() {
        return "SslCloseNotifyEvent[context=" + this.context() + "]";
    }
}
