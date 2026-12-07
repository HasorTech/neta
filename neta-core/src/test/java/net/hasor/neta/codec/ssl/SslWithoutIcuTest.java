/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

public class SslWithoutIcuTest {
    @Test
    @Timeout(75)
    public void tlsIdentityWithoutIcu(@TempDir Path workDir) throws Exception {
        TlsTestProcess.withoutIcu(workDir, SslWithoutIcuTest.class);
    }
}
