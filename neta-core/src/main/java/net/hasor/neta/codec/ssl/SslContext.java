/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.security.cert.Certificate;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.neta.channel.SoChannel;

/**
 * Per-channel TLS state exposed to pipeline handlers.
 * <p>An instance is created by {@link SslDuplex#onInit(String, int, int, net.hasor.neta.channel.ProtoContext)}
 * and stored in the active {@link net.hasor.neta.channel.ProtoContext}. Upper handlers can inspect it
 * to determine whether the TLS handshake has finished, which TLS version, cipher suite, and ALPN
 * protocol were negotiated, and what SNI host was requested.
 * <p><b>Typical usage:</b>
 * <pre>
 *   SslContext ssl = protoContext.context(SslContext.class);
 *   if (ssl != null &amp;&amp; ssl.isReady()) {
 *       String alpn = ssl.getApplicationProtocol();
 *   }
 * </pre>
 * <ul>
 *   <li>{@link #isReady()} reports whether TLS is currently enabled and the handshake reached
 *       {@link SslHandshakeStatus#Finish}.</li>
 *   <li>{@link #getProtocol()} exposes the negotiated TLS version independently of configuration.</li>
 *   <li>{@link #getCipherSuite()} exposes the negotiated cipher suite.</li>
 *   <li>{@link #getApplicationProtocol()} exposes only the negotiated ALPN result, never a configured default.</li>
 *   <li>{@link #getSniHostName()} exposes requested SNI information when available.</li>
 *   <li>{@link #closeSSL()} and {@link #openSSL()} are local control switches on the current SSL wrapper.
 *       They are not a general-purpose renegotiation or full STARTTLS orchestration API by themselves.</li>
 * </ul>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-18
 * @see SslDuplex
 * @see SslConfig
 */
public interface SslContext {

    /** return ssl cert config. */
    SslCertConfig getConfig();

    SoChannel<?> getChannel();

    /** SSL server side */
    boolean isServer();

    /** SSL Client side */
    boolean isClient();

    /** return SSL status Active */
    boolean isReady();

    /**
     * Returns the negotiated SSL/TLS version, for example {@code TLSv1.2} or {@code TLSv1.3}.
     * This is session metadata, not the configured list of enabled versions. Applications must
     * still check {@link #isReady()} before using the encrypted connection.
     * @return the negotiated version, or {@code null} before a session is established
     */
    String getProtocol();

    /**
     * Returns the negotiated SSL/TLS cipher suite, for example {@code TLS_AES_128_GCM_SHA256}.
     * @return the negotiated cipher suite, or {@code null} if unavailable
     */
    String getCipherSuite();

    /**
     * Returns the peer certificates of the established TLS session, leaf first.
     * The returned array is a defensive copy. This query neither changes the session nor
     * performs additional trust or application-origin authorization checks; authentication
     * remains governed by the backend and its configured trust policy.
     * @return a nonempty certificate array belonging to the caller
     * @throws SSLPeerUnverifiedException if TLS is not ready or no peer certificates are available
     */
    Certificate[] getPeerCertificates() throws SSLPeerUnverifiedException;

    /**
     * Returns the local certificates used by the established TLS session, leaf first.
     * The returned array belongs to the caller; configured but unused certificates are not returned.
     * This query does not verify an application origin or revalidate certificate trust.
     * @return a defensive copy, or an empty array when TLS is not ready or no local certificate was used
     */
    Certificate[] getLocalCertificates();

    /**
     * Returns the name of the negotiated application-level protocol.
     * <p>A configured default is a local preference, not a negotiation result. Applications that
     * permit an unnegotiated fallback can inspect {@link SslCertConfig#resolveDefaultProtocol()}
     * separately through {@link #getConfig()}. A protocol result does not replace {@link #isReady()}.
     * @return the negotiated name, or {@code null} when no protocol has been negotiated
     */
    String getApplicationProtocol();

    /** Returns the client's reference host for peer verification or, on the server, the remote socket host. */
    String getPeerHost();

    /** Returns the host name of the peer of this session. The host port is not authenticated. */
    int getPeerPort();

    /** Returns the SNI host configured for ClientHello or received by the server, if available. */
    String getSniHostName();

    /**
     * Explicitly request plaintext operation on the existing transport. Pending plaintext is
     * held until both TLS closure alerts have been exchanged. The peer must independently opt
     * into plaintext; receiving its close_notify alone never enables unauthenticated traffic.
     */
    void closeSSL();

    /** switch to encryption, there is keep connect, close SSL. */
    void openSSL();

    /**
     * Starts a new handshake on an established TLS 1.2 or OpenSSL DTLS 1.2 connection. Use
     * {@link SslHandshakeEvent} with {@code isInitial() == false} to observe completion.
     * Call outside the channel's pipeline, for example from an asynchronous event subscriber.
     * @throws UnsupportedOperationException if the engine or negotiated protocol cannot renegotiate
     * @throws IllegalStateException if the channel is closing, a handshake is in progress,
     *         the initial handshake has not completed, or the call is made within the pipeline
     * @throws SSLException if the SSL engine rejects the request to start a new handshake
     */
    void renegotiate() throws SSLException;

    /**
     * Requests a sending key update on an established OpenSSL TLS 1.3 connection.
     * Call outside the channel pipeline. Returning means the update was requested locally.
     * QUIC exposes its own operation on the connection channel.
     * @throws UnsupportedOperationException if this context does not support TLS 1.3 key updates
     * @throws IllegalStateException if the channel is closing, the handshake is incomplete,
     *         the engine is busy, or the call is made within the pipeline
     * @throws SSLException if the SSL engine rejects the update
     */
    default void updateKeys() throws SSLException {
        throw new UnsupportedOperationException("This SSL context does not support TLS key updates");
    }
}
