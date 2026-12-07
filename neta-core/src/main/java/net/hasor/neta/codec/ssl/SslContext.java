/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.security.cert.Certificate;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.neta.channel.SoChannel;

/**
 * Per-channel TLS state exposed to pipeline handlers.
 * <p>An instance is created by {@link SslDuplex#onInit(String, int, int, net.hasor.neta.channel.ProtoContext)}
 * and stored in the active {@link net.hasor.neta.channel.ProtoContext}. Upper handlers can inspect it
 * to determine whether the TLS handshake has finished, which TLS version and ALPN protocol were
 * negotiated, and what SNI host was requested.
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

    /** Returns the host name of the peer of this session. The host name is not authenticated. */
    String getPeerHost();

    /** Returns the host name of the peer of this session. The host port is not authenticated. */
    int getPeerPort();

    /** Returns the SNI (Server Name Indication) host name. */
    String getSniHostName();

    /**
     * Explicitly request plaintext operation on the existing transport. Pending plaintext is
     * held until both TLS closure alerts have been exchanged. The peer must independently opt
     * into plaintext; receiving its close_notify alone never enables unauthenticated traffic.
     */
    void closeSSL();

    /** switch to encryption, there is keep connect, close SSL. */
    void openSSL();

    //    /** switch to no encryption, there is keep connect, close SSL. */
    //    void renegotiate();
}
