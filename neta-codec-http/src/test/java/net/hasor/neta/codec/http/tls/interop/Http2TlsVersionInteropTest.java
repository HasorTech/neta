/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

public class Http2TlsVersionInteropTest {
    @Test
    @Timeout(75)
    public void legacyTlsInterop(@TempDir Path workDir) throws Exception {
        TlsTestProcess.legacyTls(workDir, LegacyTlsInteropCases.class);
    }
}
