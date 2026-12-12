/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssl;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslProvider;

/** Formats the startup line for an SSL example listener. */
public final class SslExampleSupport {
    private SslExampleSupport() {
    }

    public static String listeningMessage(NetListen listener, String transport, SslConfig config) {
        String provider = SslProvider.resolve(config, false) == SslProvider.OPEN_SSL ? "OpenSSL" : "JSSE";
        return "listening on " + listener.getLocalAddr() + ", transport=" + transport + ", provider=" + provider;
    }
}
