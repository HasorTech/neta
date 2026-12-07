/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.hasor.neta.codec.http.multipart;

/** Immutable multipart parsing budgets, independent of outer HTTP header and body limits. */
public record MultipartLimits(int maxHeaderBytes, int maxParts) {
    /** Resource-policy defaults, not protocol maxima: 8 KiB of headers per part and 128 parts. */
    public static final MultipartLimits DEFAULT = new MultipartLimits(8192, 128);

    /**
     * @param maxHeaderBytes positive per-part wire-byte budget, including line endings, folding and the empty separator line
     * @param maxParts positive number of parts, including those discarded for missing or invalid metadata
     */
    public MultipartLimits {
        if (maxHeaderBytes <= 0 || maxParts <= 0) {
            throw new IllegalArgumentException("Multipart limits must be positive");
        }
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof MultipartLimits other && this.maxHeaderBytes == other.maxHeaderBytes && this.maxParts == other.maxParts;
    }

    @Override
    public int hashCode() {
        int hash = Integer.hashCode(this.maxHeaderBytes);
        hash = 31 * hash + Integer.hashCode(this.maxParts);
        return hash;
    }

    @Override
    public String toString() {
        return "MultipartLimits[maxHeaderBytes=" + this.maxHeaderBytes + ", maxParts=" + this.maxParts + "]";
    }
}
