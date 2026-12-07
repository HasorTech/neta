/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;

/** Transfer mode and terminal lifecycle owned by {@link SslHandle}. */
enum SslStateEnum {
    TLS,

    /** Plaintext is allowed only after the TLS shutdown conditions for that direction are met. */
    PLAINTEXT_REQUESTED,

    /** Application traffic is rejected while failure reporting and channel closure complete. */
    FAILED,

    /** No new operations may enter; buffers are released after active calls return. */
    DISPOSED
}
