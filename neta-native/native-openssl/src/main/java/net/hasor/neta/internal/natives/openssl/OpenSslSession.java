/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.security.Principal;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.*;
import net.hasor.cobble.StringUtils;

final class OpenSslSession implements SSLSession {
    private final    OpenSslEngine                     engine;
    private final    long                              created     = System.currentTimeMillis();
    private final    ConcurrentHashMap<String, Object> values      = new ConcurrentHashMap<>();
    private volatile boolean                           valid       = true;
    private volatile String                            protocol    = "NONE";
    private volatile String                            cipher      = "SSL_NULL_WITH_NULL_NULL";
    private volatile List<SNIServerName>               serverNames = List.of();
    private volatile X509Certificate[]                 peerCertificates;
    private volatile X509Certificate[]                 localCertificates;

    OpenSslSession(OpenSslEngine engine) {
        this.engine = engine;
    }

    void negotiated(String protocol, String cipher, String sni, X509Certificate[] peer, X509Certificate[] local) {
        this.protocol = protocol;
        this.cipher = cipher;
        this.serverNames = sni == null ? List.of() : List.of(new SNIHostName(sni));
        this.peerCertificates = peer;
        this.localCertificates = local;
    }

    List<SNIServerName> getRequestedServerNames() {
        return this.serverNames;
    }

    @Override
    public byte[] getId() {
        return new byte[0];
    }

    @Override
    public SSLSessionContext getSessionContext() {
        return null;
    }

    @Override
    public long getCreationTime() {
        return this.created;
    }

    @Override
    public long getLastAccessedTime() {
        return this.created;
    }

    @Override
    public void invalidate() {
        this.valid = false;
    }

    @Override
    public boolean isValid() {
        return this.valid && !StringUtils.equalsIgnoreCase("NONE", this.protocol);
    }

    @Override
    public void putValue(String name, Object value) {
        Object previous = this.values.put(Objects.requireNonNull(name), Objects.requireNonNull(value));
        this.notifyUnbound(name, previous);
        if (value instanceof SSLSessionBindingListener listener) {
            listener.valueBound(new SSLSessionBindingEvent(this, name));
        }
    }

    @Override
    public Object getValue(String name) {
        return this.values.get(name);
    }

    @Override
    public void removeValue(String name) {
        this.notifyUnbound(name, this.values.remove(name));
    }

    private void notifyUnbound(String name, Object value) {
        if (value instanceof SSLSessionBindingListener listener) {
            listener.valueUnbound(new SSLSessionBindingEvent(this, name));
        }
    }

    @Override
    public String[] getValueNames() {
        return this.values.keySet().toArray(String[]::new);
    }

    @Override
    public Certificate[] getPeerCertificates() throws SSLPeerUnverifiedException {
        X509Certificate[] peer = this.peerCertificates;
        if (peer == null || peer.length == 0) {
            throw new SSLPeerUnverifiedException("OpenSSL peer did not present a verified certificate");
        }
        return peer.clone();
    }

    @Override
    public Certificate[] getLocalCertificates() {
        X509Certificate[] local = this.localCertificates;
        return local == null ? null : local.clone();
    }

    @Override
    public Principal getPeerPrincipal() throws SSLPeerUnverifiedException {
        return ((X509Certificate) this.getPeerCertificates()[0]).getSubjectX500Principal();
    }

    @Override
    public Principal getLocalPrincipal() {
        X509Certificate[] local = this.localCertificates;
        return local == null || local.length == 0 ? null : local[0].getSubjectX500Principal();
    }

    @Override
    public String getCipherSuite() {
        return this.cipher;
    }

    @Override
    public String getProtocol() {
        return this.protocol;
    }

    @Override
    public String getPeerHost() {
        return this.engine.getPeerHost();
    }

    @Override
    public int getPeerPort() {
        return this.engine.getPeerPort();
    }

    @Override
    public int getPacketBufferSize() {
        return OpenSslEngine.PACKET_SIZE;
    }

    @Override
    public int getApplicationBufferSize() {
        return this.engine.applicationBufferSize();
    }
}
