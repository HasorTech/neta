/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SslCipherSuiteTest {
    @Test
    public void tls12RequiredCipherIsNotTls13Only() {
        assertFalse(Arrays.asList(SslUtils.DEFAULT_TLSV13_CIPHER_SUITES).contains("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"));
        assertTrue(Arrays.asList(SslUtils.DEFAULT_CIPHER_SUITES).contains("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"));
    }

    @Test
    public void legacyCbcCipherIsNotTls13Only() {
        assertFalse(Arrays.asList(SslUtils.DEFAULT_TLSV13_CIPHER_SUITES).contains("TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA"));
        assertTrue(Arrays.asList(SslUtils.DEFAULT_CIPHER_SUITES).contains("TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA"));
    }
}
