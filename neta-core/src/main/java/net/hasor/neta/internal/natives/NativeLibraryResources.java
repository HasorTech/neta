/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives;
import java.io.IOException;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.internal.natives.openssl.OpenSslEngineProvider;
import net.hasor.neta.internal.natives.process.NativeProcess;
import net.hasor.neta.internal.natives.udp.NativeUdpPacketInfo;
import net.hasor.neta.internal.natives.unix.NativeUnix;

/** Entry points for the native libraries bundled with Neta. Load each backend independently. */
public final class NativeLibraryResources {
    private NativeLibraryResources() {
    }

    public static OpenSslEngineProvider openSsl() {
        return OpenSslHolder.INSTANCE;
    }

    public static NativeUdpPacketInfo udpPacketInfo(DatagramChannel channel) throws IOException {
        return new NativeUdpPacketInfo(channel);
    }

    public static NativeProcess process() {
        return ProcessHolder.INSTANCE;
    }

    public static NativeUnix unix() {
        return UnixHolder.INSTANCE;
    }

    private static final class OpenSslHolder {
        private static final OpenSslEngineProvider INSTANCE = new OpenSslEngineProvider();
    }

    private static final class ProcessHolder {
        private static final NativeProcess INSTANCE = new NativeProcess();
    }

    private static final class UnixHolder {
        private static final NativeUnix INSTANCE = new NativeUnix();
    }
}