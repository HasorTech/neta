/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.crypto;
import java.security.*;
import java.security.spec.AlgorithmParameterSpec;
import javax.crypto.Mac;
import javax.crypto.MacSpi;

public final class QuicFaultMacProvider extends Provider {
    public QuicFaultMacProvider() {
        super("NetaQuicFaultMac", "1", "Isolated QUIC key derivation failure test");
        put("Mac.HmacSHA256", FaultMac.class.getName());
    }

    public static final class FaultMac extends MacSpi {
        private static Provider delegateProvider;
        private static int      failAt;
        private static int      calls;
        private final  Mac      delegate;

        public FaultMac() throws Exception {
            this.delegate = Mac.getInstance("HmacSHA256", delegateProvider);
        }

        public static void useDefaultProvider() throws Exception {
            delegateProvider = Mac.getInstance("HmacSHA256").getProvider();
        }

        public static int calls() {
            return calls;
        }

        public static void reset(int failureIndex) {
            calls = 0;
            failAt = failureIndex;
        }

        @Override
        protected int engineGetMacLength() {
            return this.delegate.getMacLength();
        }

        @Override
        protected void engineInit(Key key, AlgorithmParameterSpec params) throws InvalidKeyException, InvalidAlgorithmParameterException {
            this.delegate.init(key, params);
        }

        @Override
        protected void engineUpdate(byte input) {
            this.delegate.update(input);
        }

        @Override
        protected void engineUpdate(byte[] input, int offset, int length) {
            this.delegate.update(input, offset, length);
        }

        @Override
        protected byte[] engineDoFinal() {
            int index = ++calls;
            if (index == failAt) {
                throw new ProviderException("injected HKDF failure " + index);
            }
            return this.delegate.doFinal();
        }

        @Override
        protected void engineReset() {
            this.delegate.reset();
        }
    }
}
