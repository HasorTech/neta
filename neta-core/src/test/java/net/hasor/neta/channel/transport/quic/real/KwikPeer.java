/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.security.cert.X509Certificate;
import java.util.List;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.cert.jcajce.JcaX509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;

public final class KwikPeer {
    private KwikPeer() {
    }

    public static JcaX509v3CertificateBuilder selfSignedServerTemplate(X509Certificate leaf) throws Exception {
        var subject = leaf.getSubjectX500Principal();
        var builder = new JcaX509v3CertificateBuilder(subject, leaf.getSerialNumber(), leaf.getNotBefore(), leaf.getNotAfter(), subject, leaf.getPublicKey());
        var extensions = new JcaX509CertificateHolder(leaf).getExtensions();
        for (var type : List.of(Extension.basicConstraints, Extension.keyUsage, Extension.extendedKeyUsage, Extension.subjectAlternativeName)) {
            builder.addExtension(extensions.getExtension(type));
        }
        return builder;
    }

    @FunctionalInterface
    public interface MigrationCheck {
        void run() throws Exception;
    }

    public static void withServerMigration(MigrationCheck test) throws Exception {
        String property = "tech.kwik.server.connection-migration.enabled";
        String previous = System.setProperty(property, "true");
        try {
            test.run();
        } finally {
            if (previous == null)
                System.clearProperty(property);
            else
                System.setProperty(property, previous);
        }
    }
}
