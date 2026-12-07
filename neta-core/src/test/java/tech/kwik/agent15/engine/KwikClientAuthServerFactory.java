/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package tech.kwik.agent15.engine;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.function.Supplier;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikClientAuthServerEngine;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikOptionalClientIdentity;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.engine.impl.TlsSessionRegistryImpl;

public class KwikClientAuthServerFactory extends TlsServerEngineFactory {
    private final List<X509Certificate>                chain;
    private final PrivateKey                           key;
    private final List<SignatureScheme>                schemes;
    private final TlsSessionRegistryImpl               sessions = new TlsSessionRegistryImpl();
    private final Supplier<KwikOptionalClientIdentity> identities;

    public KwikClientAuthServerFactory(KeyStore store, char[] password, List<X509Certificate> chain, PrivateKey key, Supplier<KwikOptionalClientIdentity> identities) throws Exception {
        super(store, "localhost", password);
        this.chain = chain;
        this.key = key;
        this.schemes = preferredSignatureSchemes(chain.get(0), null);
        this.identities = identities;
    }

    @Override
    public TlsServerEngine createServerEngine(ServerMessageSender sender, TlsStatusEventHandler handler) {
        var engine = new KwikClientAuthServerEngine(chain, key, schemes, sender, handler, sessions);
        return identities.get().install(engine, sender, handler);
    }

    @Override
    public void dispose() {
        sessions.shutdown();
        super.dispose();
    }
}
