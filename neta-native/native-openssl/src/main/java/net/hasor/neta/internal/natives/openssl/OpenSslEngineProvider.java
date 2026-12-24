/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.io.IOException;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.net.ssl.SSLEngine;

/** Loads the OpenSSL JNI bridge and creates TLS or DTLS engines. */
public final class OpenSslEngineProvider {
    private static final int       JNI_ABI_VERSION    = 5;
    private static final String    LIBRARY_NAME       = "neta_openssl";
    private static final String    LIBRARY_PROPERTIES = "neta.openssl.native";
    private final        String    version;
    private final        Throwable failure;

    public OpenSslEngineProvider() {
        String runtimeVersion = null;
        Throwable unavailable = null;
        try {
            loadLibrary();
            runtimeVersion = OpenSslNative.runtimeVersion(JNI_ABI_VERSION);
            if (runtimeVersion == null) {
                throw new IOException("Incompatible Neta JNI ABI or OpenSSL runtime");
            }
        } catch (IOException | LinkageError | RuntimeException failure) {
            unavailable = failure;
        }
        this.version = runtimeVersion;
        this.failure = unavailable;
    }

    /** Reports the actual OpenSSL runtime version, or null if the JNI library is unavailable. */
    public String versionString() {
        return this.version;
    }

    public boolean supports(String[] protocols, String[] ciphers) {
        return this.version != null && OpenSslSettings.supports(protocols, ciphers);
    }

    public void requireAvailable() throws IOException {
        if (this.failure != null) {
            throw new IOException("OpenSSL engine is unavailable", this.failure);
        }
    }

    /** The expected SNI name is literal. Use ASCII A-labels for international names. */
    public SSLEngine createEngine(OpenSslSettings settings, Function<List<String>, String> alpnSelector, Supplier<String> endpointAlgorithm, Supplier<String> expectedSni) throws IOException {
        this.requireAvailable();
        return new OpenSslEngine(settings, alpnSelector, endpointAlgorithm, expectedSni);
    }

    private static void loadLibrary() throws IOException {
        try {
            var path = NativeLibraryResolver.resolve(OpenSslNative.class, LIBRARY_NAME, LIBRARY_PROPERTIES);
            System.load(path.toString());
        } catch (IOException resolutionFailure) {
            if (!System.getProperty(LIBRARY_PROPERTIES + ".library", "").isEmpty()) {
                throw resolutionFailure;
            }
            try {
                System.loadLibrary(LIBRARY_NAME);
            } catch (LinkageError unavailable) {
                resolutionFailure.addSuppressed(unavailable);
                throw resolutionFailure;
            }
        }
    }
}
