/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class QuicResumptionCleanupTest {
    @TempDir
    Path directory;

    @Test
    void missingCredentialDuringReloadClearsConsumedTicketSecret() throws Exception {
        FailingConfig config = new FailingConfig();
        config.setAppProtocol(new String[] { "neta-quic-test" });
        config.setSniHostName("localhost");
        config.setTrustManagers(QuicTlsTestSupport.clientConfig().getTrustManagers());
        config.setPemCertChain("ssl/ca/server.crt");
        config.setPemPrivate("ssl/ca/server.pem");
        config.missing = directory.resolve("missing.pem").toUri().toString();
        byte[] ticket = new byte[32];
        byte[] psk = new byte[32];
        new SecureRandom().nextBytes(ticket);
        Arrays.fill(psk, (byte) 7);
        var chain = QuicTlsTestSupport.certificate();
        QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, ticket, psk, 30, 0, config, "localhost", 443, "neta-quic-test", chain, chain);
        var erased = QuicResumptionCache.CLIENT.ticketErasureStatus(QuicVersion.VERSION_1, ticket, config, "localhost", 443, "neta-quic-test");
        assertNotNull(erased);
        assertFalse(erased.getAsBoolean());
        var snapshots = QuicResumptionCache.CLIENT.clientTicketSnapshots(config, 443);
        try {
            config.failLoad = true;
            assertEquals(1, snapshots.size());
            assertTrue(snapshots.get(0).credentialsUnchanged());
        } finally {
            snapshots.forEach(QuicResumptionCache.Session::close);
        }
        QuicTlsEngine client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
        client.setResumptionPeerPort(443);
        assertNotNull(client.generateClientHello());
        assertTrue(erased.getAsBoolean());
    }

    private static final class FailingConfig extends SslCertConfig {
        String  missing;
        boolean failLoad;

        @Override
        public String getPemPrivate() {
            if (failLoad && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals("net.hasor.neta.codec.ssl.SslCertHelper")))) {
                return this.missing;
            }
            return super.getPemPrivate();
        }
    }
}
