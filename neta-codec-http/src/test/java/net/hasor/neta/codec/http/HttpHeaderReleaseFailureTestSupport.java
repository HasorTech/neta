/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ByteBuf;

abstract class HttpHeaderReleaseFailureTestSupport {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    final Throwable failure;

    HttpHeaderReleaseFailureTestSupport(boolean error) {
        this.failure = error ? new AssertionError("injected header release") : new IllegalStateException("injected header release");
    }

    void failRelease() {
        if (this.failure instanceof Error) {
            throw (Error) this.failure;
        }
        throw (RuntimeException) this.failure;
    }

    static Throwable caught(Runnable action) {
        try {
            action.run();
            return null;
        } catch (Throwable failure) {
            return failure;
        }
    }

    static ByteBuf ascii(String value) {
        return ByteBuf.wrap(value.getBytes(StandardCharsets.US_ASCII));
    }

    static final class OwnedText implements CharSequence, Release {
        private final String   value;
        private final ByteBuf  owned;
        private final Runnable callback;
        int releases;

        OwnedText(String value, Runnable callback) {
            this.value = value;
            this.owned = ascii(value);
            this.callback = callback;
        }

        @Override
        public int length() {
            return this.value.length();
        }

        @Override
        public char charAt(int index) {
            return this.value.charAt(index);
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return this.value.subSequence(start, end);
        }

        @Override
        public String toString() {
            return this.value;
        }

        @Override
        public void release() {
            this.releases++;
            this.owned.release();
            if (this.callback != null) {
                this.callback.run();
            }
        }

        void clean() {
            if (!this.owned.isFree()) {
                this.owned.release(this.owned.refCnt());
            }
        }
    }
}
