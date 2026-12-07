/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package tech.kwik.core.crypto;

/** Submits a partial TLS message through Kwik's ordinary CRYPTO sender. */
public final class KwikCryptoTestAccess {
    private KwikCryptoTestAccess() {
    }

    public static void write(CryptoStream stream, byte[] handshakeBytes) {
        stream.write(handshakeBytes);
    }
}
