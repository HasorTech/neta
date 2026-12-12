/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives;
import java.io.IOException;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.internal.natives.openssl.OpenSslEngineProvider;
import net.hasor.neta.internal.natives.udp.NativeUdpPacketInfo;

/** Entry points for the native libraries bundled with Neta. */
public final class NativeLibraryResources {
    private NativeLibraryResources() {
    }

    public static OpenSslEngineProvider openSsl() {
        return OpenSslHolder.INSTANCE;
    }

    public static NativeUdpPacketInfo udpPacketInfo(DatagramChannel channel) throws IOException {
        return new NativeUdpPacketInfo(channel);
    }

    // UDP can be used without probing OpenSSL.
    private static final class OpenSslHolder {
        private static final OpenSslEngineProvider INSTANCE = new OpenSslEngineProvider();
    }
}