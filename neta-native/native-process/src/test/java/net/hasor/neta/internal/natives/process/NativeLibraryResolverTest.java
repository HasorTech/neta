/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.internal.natives.process;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class NativeLibraryResolverTest {
    private final NativeLibraryResolver resolver = new NativeLibraryResolver();
    private final Properties            original = System.getProperties();

    @BeforeEach
    void isolateProperties() {
        System.setProperties((Properties) this.original.clone());
        System.clearProperty("neta.process.library");
    }

    @AfterEach
    void restoreProperties() {
        System.setProperties(this.original);
    }

    @ParameterizedTest
    @CsvSource({ "Linux, amd64, gnu, linux-x86_64-gnu", //
            "Linux, aarch64, musl, linux-arm64-musl", //
            "Mac OS X, x86_64, , macos-x86_64", //
            "Darwin, arm64, , macos-arm64", //
            "Windows 11, amd64, , windows-x86_64", //
            "OHOS, aarch64, , ohos-arm64", //
            "HarmonyOS, arm64, , ohos-arm64" })
    void selectsPlatformDirectory(String os, String arch, String abi, String expected) {
        System.setProperty("os.name", os);
        System.setProperty("os.arch", arch);
        if (abi != null) {
            System.setProperty("neta.process.abi", abi);
        }
        assertEquals(expected, this.resolver.platform());
    }

    @Test
    void explicitLibraryTakesPrecedenceOverPlatform() throws Exception {
        String external = System.mapLibraryName("external");
        System.setProperty("os.arch", "unavailable");
        System.setProperty("neta.process.library", external);
        assertEquals(Path.of(external).toAbsolutePath(), this.resolver.resolve());
    }

    @Test
    void unsupportedSystemDoesNotLoadAMacLibrary() {
        System.setProperty("os.name", "unknown");
        System.setProperty("os.arch", "amd64");
        IOException failure = assertThrows(IOException.class, this.resolver::resolve);
        assertTrue(failure.getMessage().contains("unknown-x86_64"));
        assertTrue(failure.getMessage().contains("neta_process"));
    }
}
