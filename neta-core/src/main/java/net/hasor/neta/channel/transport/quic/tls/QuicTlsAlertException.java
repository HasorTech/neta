/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.security.cert.*;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import javax.net.ssl.SSLHandshakeException;

public final class QuicTlsAlertException extends SSLHandshakeException {
    private final int alert;

    public QuicTlsAlertException(int alert, String message) {
        super(message);
        this.alert = alert;
    }

    public static int forHandshakeFailure(Exception failure) {
        if (failure instanceof QuicTlsAlertException tls) {
            return tls.alert;
        }
        if (!(failure instanceof CertificateException)) {
            return -1;
        }
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
            CertPathValidatorException.Reason reason = cause instanceof CertPathValidatorException validation ? validation.getReason() : null;
            if (cause instanceof CertificateRevokedException || reason == CertPathValidatorException.BasicReason.REVOKED) {
                return 44;
            }
            if (cause instanceof CertificateExpiredException || cause instanceof CertificateNotYetValidException || reason == CertPathValidatorException.BasicReason.EXPIRED || reason == CertPathValidatorException.BasicReason.NOT_YET_VALID) {
                return 45;
            }
            if (reason == PKIXReason.NO_TRUST_ANCHOR) {
                return 48;
            }
        }
        return 42;
    }

}
