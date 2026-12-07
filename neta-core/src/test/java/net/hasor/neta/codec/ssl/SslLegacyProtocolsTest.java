/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class SslLegacyProtocolsTest {
    @Test
    @Timeout(75)
    void negotiatesLegacyTlsInSeparateJvm(@TempDir Path workDir) throws Exception {
        TlsTestProcess.legacyTls(workDir, SslLegacyProtocolsTest.class);
    }
}
