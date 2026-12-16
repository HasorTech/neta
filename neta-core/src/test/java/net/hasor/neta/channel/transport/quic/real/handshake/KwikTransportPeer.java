/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramSocket;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.ssl.SslCertConfig;
import tech.kwik.agent15.NewSessionTicket;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.engine.*;
import tech.kwik.agent15.engine.impl.KwikBinderAccess;
import tech.kwik.agent15.engine.impl.TlsClientEngineImpl;
import tech.kwik.agent15.extension.ApplicationLayerProtocolNegotiationExtension;
import tech.kwik.agent15.extension.Extension;
import tech.kwik.agent15.extension.ServerNameExtension;
import tech.kwik.agent15.extension.SignatureAlgorithmsExtension;
import tech.kwik.agent15.handshake.*;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.Logger;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.server.impl.KwikFixtureServer;
import tech.kwik.core.tls.QuicTransportParametersExtension;

/** Configures transport parameters beyond those available through the pinned Kwik public builders. */
public final class KwikTransportPeer extends TlsServerEngineFactory {
    @FunctionalInterface
    private interface ServerEngineSetup {
        TlsServerEngine install(TlsServerEngine engine, ServerMessageSender sender, TlsStatusEventHandler handler);
    }

    private final Version                                                          version;
    private final ServerEngineSetup                                                engineSetup;
    private final Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets;
    private final BiConsumer<TlsStatusEventHandler, TransportParameters>           configureParameters;
    private final Supplier<Version>                                                preferredVersion;

    private KwikTransportPeer(KeyStore keys, char[] password, QuicVersion version, BiConsumer<TlsStatusEventHandler, TransportParameters> configureParameters, Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets, Supplier<Version> preferredVersion, ServerEngineSetup engineSetup) throws CertificateException {
        super(keys, "localhost", password);
        this.version = Version.of(version);
        this.configureParameters = configureParameters;
        this.tickets = tickets;
        this.preferredVersion = preferredVersion;
        this.engineSetup = engineSetup;
    }

    /** Use a single-packet server handshake when a test needs the initial congestion window. */
    public static X509Certificate useCompactServerCertificate(SslCertConfig ssl) {
        ssl.setPrivateKeyDirect(KwikTlsCertificates.ecKey);
        ssl.setCertChainDirect(new X509Certificate[] { KwikTlsCertificates.ecCertificate });
        return KwikTlsCertificates.ecCertificate;
    }

    public static void configureClientTransportParameters(QuicClientConnection client, QuicVersion version, Consumer<TransportParameters> configure) throws Exception {
        configureClientHelloExtensions(client, extensions -> extensions.replaceAll(extension -> {
            if (extension instanceof QuicTransportParametersExtension transport) {
                var parameters = transport.getTransportParameters();
                configure.accept(parameters);
                return transportExtension(Version.of(version), parameters, Role.Client);
            }
            return extension;
        }));
    }

    public static tech.kwik.agent15.extension.Extension replaceTransportParameters(QuicTransportParametersExtension extension, java.util.function.LongPredicate remove, byte[] replacement) {
        byte[] raw = extension.getBytes();
        var src = ByteBuffer.wrap(raw);
        src.position(4);
        var payload = ByteBuffer.allocate(raw.length + replacement.length);
        try {
            while (src.hasRemaining()) {
                int start = src.position();
                long id = VariableLengthInteger.parseLong(src);
                int size = Math.toIntExact(VariableLengthInteger.parseLong(src));
                src.position(src.position() + size);
                if (!remove.test(id))
                    payload.put(raw, start, src.position() - start);
            }
        } catch (tech.kwik.core.generic.InvalidIntegerEncodingException invalid) {
            throw new IllegalArgumentException(invalid);
        }
        payload.put(replacement);
        return wireExtension(extension.getType(), Arrays.copyOf(payload.array(), payload.position()));
    }

    public static ServerConnector openWithTransportEncoding(DatagramSocket socket, QuicVersion version, Function<QuicTransportParametersExtension, tech.kwik.agent15.extension.Extension> encode, Logger log) throws Exception {
        return open(socket, List.of(version), (handler, parameters) -> {
        }, List::of, log, null, false, (engine, sender, handler) -> withServerTransportEncoding(engine, encode));
    }

    static void offerCertificateSignatureSchemes(QuicClientConnection client, int... schemes) {
        var payload = ByteBuffer.allocate(2 + 2 * schemes.length);
        payload.putShort((short) (2 * schemes.length));
        for (int scheme : schemes) {
            payload.putShort((short) scheme);
        }
        addClientExtension(client, 50, payload.array());
    }

    public static void addClientExtension(QuicClientConnection client, int type, byte[] payload) {
        addClientExtension(client, wireExtension(type, payload));
    }

    public static tech.kwik.agent15.extension.Extension wireExtension(int type, byte[] payload) {
        return new tech.kwik.agent15.extension.Extension() {
            public int getType() {
                return type;
            }

            public byte[] getBytes() {
                return ByteBuffer.allocate(4 + payload.length).putShort((short) type).putShort((short) payload.length).put(payload).array();
            }
        };
    }

    public static void addClientExtension(QuicClientConnection client, tech.kwik.agent15.extension.Extension extension) {
        ((TlsClientEngine) KwikConnectionTestAccess.tlsEngine((QuicConnectionImpl) client)).add(extension);
    }

    static void useClientIdentity(QuicClientConnection client, java.security.cert.X509Certificate leaf, java.security.PrivateKey key) {
        var engine = (TlsClientEngine) KwikConnectionTestAccess.tlsEngine((QuicConnectionImpl) client);
        engine.setClientCertificateCallback(authorities -> new CertificateWithPrivateKey(leaf, key));
    }

    public static void useServerName(QuicClientConnection client, String name) {
        configureClientHelloExtensions(client, extensions -> extensions.replaceAll(extension -> extension instanceof ServerNameExtension ? new ServerNameExtension(name) : extension));
    }

    public static void offerPskModes(QuicClientConnection peer, byte... modes) {
        configureClientHelloExtensions(peer, extensions -> {
            var previous = extensions.stream().filter(item -> item.getType() == 45).findFirst().orElseThrow();
            if (modes.length == 0) {
                extensions.remove(previous);
            } else {
                var payload = ByteBuffer.allocate(1 + modes.length).put((byte) modes.length).put(modes);
                extensions.set(extensions.indexOf(previous), wireExtension(45, payload.array()));
            }
        });
    }

    public static void configureClientHelloExtensions(QuicClientConnection peer, Consumer<List<tech.kwik.agent15.extension.Extension>> configure) {
        configureClientHello(peer, configure, wire -> {
        });
    }

    static void configureClientHello(QuicClientConnection peer, Consumer<List<tech.kwik.agent15.extension.Extension>> configure, Consumer<byte[]> editWire) {
        var connection = (QuicConnectionImpl) peer;
        var engine = (TlsClientEngineImpl) KwikConnectionTestAccess.tlsEngine(connection);
        // Agent15 retains this ClientHello's serialized bytes for its handshake transcript.
        // Reserve TLS padding so the wire edit can keep that same byte array and length.
        var padding = wireExtension(21, new byte[128]);
        engine.add(padding);
        var initial = new CryptoStream(KwikConnectionTestAccess.version(connection), EncryptionLevel.Initial, Role.Client, engine, KwikConnectionTestAccess.logger(connection), KwikConnectionTestAccess.sender(connection)) {
            private ClientHello lastEncoded;

            @Override
            public void write(HandshakeMessage message, boolean flush) {
                if (message instanceof ClientHello hello && hello != lastEncoded) {
                    var extensions = new ArrayList<>(hello.getExtensions());
                    int originalSize = extensions.stream().mapToInt(ext -> ext.getBytes().length).sum();
                    configure.accept(extensions);
                    int index = extensions.indexOf(padding);
                    if (index < 0)
                        throw new IllegalStateException("ClientHello fixture removed its padding reservation");
                    int editedSize = extensions.stream().mapToInt(ext -> ext.getBytes().length).sum();
                    int remaining = padding.getBytes().length - 4 + originalSize - editedSize;
                    if (remaining < 0)
                        throw new IllegalArgumentException("ClientHello edit exceeds the reserved TLS padding");
                    extensions.set(index, wireExtension(21, new byte[remaining]));
                    var rewritten = new ClientHello(hello.getClientRandom(), hello.getSessionId(), hello.getCipherSuites(), extensions, new byte[0], KwikBinderAccess.current(engine));
                    var bytes = rewritten.getBytes();
                    editWire.accept(bytes);
                    var transcriptBytes = hello.getBytes();
                    if (bytes.length != transcriptBytes.length)
                        throw new IllegalStateException("Unexpected ClientHello transcript length");
                    System.arraycopy(bytes, 0, transcriptBytes, 0, bytes.length);
                    lastEncoded = hello;
                }
                super.write(message, flush);
            }
        };
        KwikConnectionTestAccess.replaceCryptoStream(connection, EncryptionLevel.Initial, initial);
    }

    public static void offerClientProtocols(QuicClientConnection peer, List<String> protocols) {
        configureClientHelloExtensions(peer, extensions -> extensions.replaceAll(extension -> extension instanceof ApplicationLayerProtocolNegotiationExtension ? new ApplicationLayerProtocolNegotiationExtension(protocols) : extension));
    }

    static void omitClientAlpn(QuicClientConnection client) {
        configureClientHelloExtensions(client, extensions -> extensions.removeIf(ApplicationLayerProtocolNegotiationExtension.class::isInstance));
    }

    static void offerOnlyEcdsaSignature(QuicClientConnection client) {
        configureClientHelloExtensions(client, extensions -> extensions.replaceAll(extension -> extension instanceof SignatureAlgorithmsExtension ? new SignatureAlgorithmsExtension(SignatureScheme.ecdsa_secp256r1_sha256) : extension));
    }

    public static KwikFixtureServer open(DatagramSocket socket, QuicVersion version, Consumer<TransportParameters> configure, Logger log) throws Exception {
        return open(socket, version, (handler, parameters) -> configure.accept(parameters), log);
    }

    public static KwikFixtureServer open(DatagramSocket socket, QuicVersion version, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Logger log) throws Exception {
        return open(socket, version, configure, List::of, log);
    }

    public static KwikFixtureServer open(DatagramSocket socket, QuicVersion version, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets, Logger log) throws Exception {
        return open(socket, version, configure, tickets, log, false, false);
    }

    static ServerConnector openWithServerHelloExtension(DatagramSocket socket, QuicVersion version, tech.kwik.agent15.extension.Extension extension, Logger log) throws Exception {
        return openWithServerHelloExtensions(socket, version, extensions -> extensions.add(extension), log);
    }

    public static ServerConnector openWithServerHelloExtensions(DatagramSocket socket, QuicVersion version, Consumer<List<tech.kwik.agent15.extension.Extension>> configure, Logger log) throws Exception {
        return openWithServerHello(socket, version, configure, wire -> {
        }, log);
    }

    static ServerConnector openWithServerHello(DatagramSocket socket, QuicVersion version, Consumer<List<tech.kwik.agent15.extension.Extension>> configure, Consumer<byte[]> editWire, Logger log) throws Exception {
        return open(socket, List.of(version), (handler, parameters) -> {
        }, List::of, log, null, false, (engine, sender, handler) -> {
            engine.setServerMessageSender(new KwikServerMessages(sender) {
                @Override
                public void send(ServerHello hello) throws IOException {
                    var extensions = new ArrayList<>(hello.getExtensions());
                    configure.accept(extensions);
                    var raw = hello.getBytes();
                    int extensionsLengthAt = 4 + 2 + 32 + 1 + (raw[38] & 0xff) + 2 + 1;
                    var block = new java.io.ByteArrayOutputStream();
                    for (var item : extensions) {
                        block.writeBytes(item.getBytes());
                    }
                    var encoded = Arrays.copyOf(raw, extensionsLengthAt + 2 + block.size());
                    var wire = ByteBuffer.wrap(encoded);
                    wire.putInt(0, 0x02000000 | (encoded.length - 4));
                    wire.position(extensionsLengthAt);
                    wire.putShort((short) block.size()).put(block.toByteArray());
                    editWire.accept(encoded);
                    if (Arrays.equals(raw, encoded)) {
                        super.send(hello);
                    } else {
                        // These malformed ServerHello cases terminate at the client's message validation.
                        super.send(new ServerHello(hello.getCipherSuite()) {
                            @Override
                            public byte[] getBytes() {
                                return encoded;
                            }
                        });
                    }
                }
            });
            return engine;
        });
    }

    static ServerConnector openWithEncryptedExtension(DatagramSocket socket, QuicVersion version, tech.kwik.agent15.extension.Extension extension, Logger log) throws Exception {
        return openWithServerTls(socket, version, engine -> engine.addServerExtensions(extension), log);
    }

    public static ServerConnector openWithServerTls(DatagramSocket socket, QuicVersion version, Consumer<TlsServerEngine> configure, Logger log) throws Exception {
        return open(socket, List.of(version), (handler, parameters) -> {
        }, List::of, log, null, false, (engine, sender, handler) -> {
            configure.accept(engine);
            return engine;
        });
    }

    public static ServerConnector openSingleVersion(DatagramSocket socket, QuicVersion version) throws Exception {
        Version supported = Version.of(version);
        return openSingleVersion(socket, version, parameters -> parameters.setVersionInformation(new TransportParameters.VersionInformation(supported, List.of(supported))), new NullLogger());
    }

    public static ServerConnector openSingleVersion(DatagramSocket socket, QuicVersion version, Consumer<TransportParameters> configure, Logger logger) throws Exception {
        return open(socket, version, (handler, parameters) -> configure.accept(parameters), List::of, logger, true, false);
    }

    static ServerConnector openForLargeHello(DatagramSocket socket, QuicVersion version, Logger logger, boolean retry, Consumer<QuicConnectionImpl> onCreate) throws Exception {
        return open(socket, List.of(version), (handler, parameters) -> {
        }, List::of, logger, null, retry, (engine, sender, handler) -> {
            onCreate.accept((QuicConnectionImpl) handler);
            return engine;
        }, QuicTlsTestSupport.serverConfig(), false, true);
    }

    static ServerConnector openHandshakePeer(DatagramSocket socket, QuicVersion version, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Logger logger, boolean retry) throws Exception {
        return open(socket, version, configure, List::of, logger, false, retry);
    }

    private static KwikFixtureServer open(DatagramSocket socket, QuicVersion version, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets, Logger log, boolean singleVersion, boolean retry) throws Exception {
        return open(socket, List.of(version), configure, tickets, log, singleVersion ? () -> Version.of(version) : null, retry, null);
    }

    public static ServerConnector openPreferredVersions(DatagramSocket socket, Supplier<Version> preferredVersion, Logger log, boolean retry) throws Exception {
        return open(socket, List.of(QuicVersion.V1, QuicVersion.V2), (handler, parameters) -> {
        }, List::of, log, preferredVersion, retry, null);
    }

    static ServerConnector sendInvalidCertificateRequest(DatagramSocket socket, QuicVersion version, CertificateRequestMessage request, Logger log) throws Exception {
        return open(socket, List.of(version), (handler, parameters) -> {
        }, List::of, log, null, false, (engine, sender, handler) -> {
            var connection = (QuicConnectionImpl) handler;
            engine.setServerMessageSender(new KwikServerMessages(sender) {
                @Override
                public void send(CertificateMessage certificate) throws IOException {
                    KwikConnectionTestAccess.cryptoStream(connection, EncryptionLevel.Handshake).write(request, true);
                    super.send(certificate);
                }
            });
            return engine;
        });
    }

    static ServerConnector requestOptionalIdentity(DatagramSocket socket, QuicVersion version, KwikOptionalClientIdentity observer, Logger log) throws Exception {
        return openClientAuthServer(socket, version, () -> observer, log);
    }

    static ServerConnector requestClientIdentityOnFullHandshake(DatagramSocket socket, QuicVersion version, Supplier<java.security.cert.X509Certificate> expectedClient, Logger log) throws Exception {
        return openClientAuthServer(socket, version, () -> new KwikOptionalClientIdentity(expectedClient.get()), log);
    }

    private static ServerConnector openClientAuthServer(DatagramSocket socket, QuicVersion version, Supplier<KwikOptionalClientIdentity> identities, Logger log) throws Exception {
        var ssl = QuicTlsTestSupport.serverConfig();
        char[] password = new char[0];
        var factory = new KwikClientAuthServerFactory(KwikEndpoints.serverKeys(ssl, password), password, List.of(ssl.getCertChainDirect()), ssl.getPrivateKeyDirect(), identities) {
            @Override
            public TlsServerEngine createServerEngine(ServerMessageSender sender, TlsStatusEventHandler handler) {
                return withServerTransportEncoding(super.createServerEngine(sender, handler), extension -> transportExtension(Version.of(version), extension.getTransportParameters(), Role.Server));
            }
        };
        try {
            return new KwikFixtureServer(socket, List.of(Version.of(version)), factory, KwikFixtureServer.defaultConfig(false), false, false, log);
        } catch (RuntimeException failure) {
            factory.dispose();
            throw failure;
        }
    }

    private static KwikFixtureServer open(DatagramSocket socket, List<QuicVersion> versions, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets, Logger log, Supplier<Version> preferredVersion, boolean retry, ServerEngineSetup setup) throws Exception {
        return open(socket, versions, configure, tickets, log, preferredVersion, retry, setup, QuicTlsTestSupport.serverConfig());
    }

    public static KwikFixtureServer open(DatagramSocket socket, QuicVersion version, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Logger log, SslCertConfig ssl) throws Exception {
        return open(socket, List.of(version), configure, List::of, log, null, false, null, ssl);
    }

    private static KwikFixtureServer open(DatagramSocket socket, List<QuicVersion> versions, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets, Logger log, Supplier<Version> preferredVersion, boolean retry, ServerEngineSetup setup, SslCertConfig ssl) throws Exception {
        return open(socket, versions, configure, tickets, log, preferredVersion, retry, setup, ssl, false, false);
    }

    public static ServerConnector openSingleCidlessConnection(DatagramSocket socket, QuicVersion version, Consumer<TransportParameters> configure, Logger log) throws Exception {
        return open(socket, List.of(version), (handler, parameters) -> configure.accept(parameters), List::of, log, null, false, null, QuicTlsTestSupport.serverConfig(), true, false);
    }

    private static KwikFixtureServer open(DatagramSocket socket, List<QuicVersion> versions, BiConsumer<TlsStatusEventHandler, TransportParameters> configure, Function<NewSessionTicketMessage, List<NewSessionTicketMessage>> tickets, Logger log, Supplier<Version> preferredVersion, boolean retry, ServerEngineSetup setup, SslCertConfig ssl, boolean singleCidlessConnection, boolean largeHello) throws Exception {
        var keys = KeyStore.getInstance("PKCS12");
        keys.load(null, null);
        char[] password = new char[0];
        keys.setKeyEntry("localhost", ssl.getPrivateKeyDirect(), password, ssl.getCertChainDirect());
        var factory = new KwikTransportPeer(keys, password, versions.get(0), configure, tickets, preferredVersion, setup);
        try {
            return new KwikFixtureServer(socket, versions.stream().map(Version::of).toList(), factory, KwikFixtureServer.defaultConfig(retry), singleCidlessConnection, largeHello, log);
        } catch (RuntimeException failure) {
            factory.dispose();
            throw failure;
        }
    }

    @Override
    public TlsServerEngine createServerEngine(ServerMessageSender sender, TlsStatusEventHandler handler) {
        var ticketSender = new KwikServerMessages(sender) {
            @Override
            public void send(NewSessionTicketMessage ticket) throws IOException {
                for (var outgoing : tickets.apply(ticket)) {
                    super.send(outgoing);
                }
            }
        };
        var engine = super.createServerEngine(ticketSender, preferredVersion == null ? handler : preferredVersionHandler(handler));
        if (engineSetup != null) {
            engine = engineSetup.install(engine, ticketSender, handler);
        }
        return withServerTransportEncoding(engine, extension -> {
            var parameters = extension.getTransportParameters();
            configureParameters.accept(handler, parameters);
            return transportExtension(version, parameters, Role.Server);
        });
    }

    private TlsStatusEventHandler preferredVersionHandler(TlsStatusEventHandler handler) {
        return new TlsStatusEventHandler() {
            @Override
            public void earlySecretsKnown() {
                handler.earlySecretsKnown();
            }

            @Override
            public void handshakeSecretsKnown() {
                handler.handshakeSecretsKnown();
            }

            @Override
            public void handshakeFinished() {
                handler.handshakeFinished();
            }

            @Override
            public void newSessionTicketReceived(NewSessionTicket ticket) {
                handler.newSessionTicketReceived(ticket);
            }

            @Override
            public void extensionsReceived(List<Extension> extensions) throws TlsProtocolException {
                // Kwik selects the first supported entry. Reorder its view of the client's offer for this peer.
                var selected = preferredVersion.get();
                for (var extension : extensions) {
                    if (extension instanceof QuicTransportParametersExtension transport) {
                        var parameters = transport.getTransportParameters();
                        var offered = parameters.getVersionInformation();
                        if (offered != null && offered.getOtherVersions().contains(selected)) {
                            parameters.setVersionInformation(new TransportParameters.VersionInformation(offered.getChosenVersion(), List.of(selected)));
                        }
                    }
                }
                handler.extensionsReceived(extensions);
            }

            @Override
            public boolean isEarlyDataAccepted() {
                return handler.isEarlyDataAccepted();
            }
        };
    }

    private static TlsServerEngine withServerTransportEncoding(TlsServerEngine engine, Function<QuicTransportParametersExtension, Extension> encode) {
        return new KwikServerTlsEngine(engine) {
            @Override
            public void addServerExtensions(Extension extension) {
                super.addServerExtensions(extension instanceof QuicTransportParametersExtension transport ? encode.apply(transport) : extension);
            }
        };
    }

    private static QuicTransportParametersExtension transportExtension(Version version, TransportParameters parameters, Role role) {
        if (parameters.getPreferredAddress() == null) {
            return new QuicTransportParametersExtension(version, parameters, role);
        }
        return new QuicTransportParametersExtension(version, parameters, role) {
            @Override
            public byte[] getBytes() {
                byte[] ordinary = super.getBytes();
                var preferred = parameters.getPreferredAddress();
                byte[] cid = preferred.getConnectionId();
                // Kwik 0.12.4 parses preferred_address but omits it when serializing.
                var wire = ByteBuffer.allocate(ordinary.length + 64);
                wire.put(ordinary);
                VariableLengthInteger.encode(0x0d, wire);
                VariableLengthInteger.encode(4 + 2 + 16 + 2 + 1 + cid.length + 16, wire);
                wire.put(preferred.getIp4() == null ? new byte[4] : preferred.getIp4().getAddress()).putShort((short) preferred.getIp4Port());
                wire.put(preferred.getIp6() == null ? new byte[16] : preferred.getIp6().getAddress()).putShort((short) preferred.getIp6Port());
                wire.put((byte) cid.length).put(cid).put(preferred.getStatelessResetToken());
                wire.putShort(2, (short) (wire.position() - 4));
                return Arrays.copyOf(wire.array(), wire.position());
            }
        };
    }
}
