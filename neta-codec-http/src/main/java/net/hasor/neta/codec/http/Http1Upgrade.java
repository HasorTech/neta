/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;

/** Protocols and request progress retained for a message carrying an Upgrade field. */
final class Http1Upgrade {
    private final List<String> protocols = new ArrayList<>(2);
    private       boolean      emptyField;
    private       long         requestSequence;
    private       boolean      connectionUpgrade;
    private       boolean      expectContinue;
    private       boolean      continued;
    private       boolean      requestComplete;

    void recordRequest(long sequence, boolean connectionUpgrade, boolean expectContinue) {
        this.requestSequence = sequence;
        this.connectionUpgrade = connectionUpgrade;
        this.expectContinue = expectContinue;
    }

    boolean matchesRequest(long sequence) {
        return this.requestSequence == sequence;
    }

    boolean hasConnectionUpgrade() {
        return this.connectionUpgrade;
    }

    boolean isWaitingForContinue() {
        return this.expectContinue && !this.continued;
    }

    void markContinued() {
        this.continued = true;
    }

    boolean isRequestComplete() {
        return this.requestComplete;
    }

    void markRequestComplete() {
        this.requestComplete = true;
    }

    boolean hasProtocols() {
        return !this.protocols.isEmpty();
    }

    void readProtocols(ByteBuf buffer, int offset, int length, boolean received) {
        int end = offset + length;
        offset = HttpHeaderUtils.skipWhitespace(buffer, offset, end);
        boolean empty = offset == end;
        boolean emptyAfterProtocols = empty && this.hasProtocols();
        if (!received && (this.emptyField || emptyAfterProtocols)) {
            throw new HttpProtocolException("empty Upgrade field combined with another field");
        }
        if (empty) {
            this.emptyField = true;
            return;
        }

        boolean afterComma = false;
        while (offset < end) {
            offset = HttpHeaderUtils.skipWhitespace(buffer, offset, end);
            if (offset == end || buffer.getUInt8(offset) == ',') {
                if (!received) {
                    throw new HttpProtocolException("empty outbound Upgrade list member");
                }

                offset++;
                continue;
            }

            int start = offset;
            offset = HttpHeaderUtils.tokenEnd(buffer, offset, end);
            if (offset == start) {
                throw new HttpProtocolException("invalid Upgrade protocol name");
            }

            if (offset < end && buffer.getUInt8(offset) == '/') {
                int version = ++offset;
                offset = HttpHeaderUtils.tokenEnd(buffer, offset, end);
                if (version == offset) {
                    throw new HttpProtocolException("empty Upgrade protocol version");
                }
            }

            int protocolEnd = offset;
            offset = HttpHeaderUtils.skipWhitespace(buffer, offset, end);
            if (offset < end && buffer.getUInt8(offset) != ',') {
                throw new HttpProtocolException("invalid Upgrade protocol list");
            }

            this.protocols.add(buffer.getString(start, protocolEnd - start, StandardCharsets.US_ASCII));
            afterComma = offset < end;
            if (afterComma) {
                offset++;
            }
        }
        if (!received && afterComma) {
            throw new HttpProtocolException("empty outbound Upgrade list member");
        }
    }

    void requireOfferedBy(Http1Upgrade offer) {
        for (String protocol : this.protocols) {
            boolean found = false;
            for (String candidate : offer.protocols) {
                if (matches(candidate, protocol)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                throw new HttpProtocolException("101 selected an unoffered protocol: " + protocol);
            }
        }
    }

    private static boolean matches(String offered, String selected) {
        int nameLength = offered.indexOf('/');
        nameLength = nameLength < 0 ? offered.length() : nameLength;
        int selectedNameLength = selected.indexOf('/');
        selectedNameLength = selectedNameLength < 0 ? selected.length() : selectedNameLength;
        // Protocol names are case-insensitive. Versions, including the slash, must match exactly.
        boolean matchingLengths = offered.length() == selected.length() && nameLength == selectedNameLength;
        return matchingLengths && offered.regionMatches(true, 0, selected, 0, nameLength) && offered.regionMatches(nameLength, selected, nameLength, offered.length() - nameLength);
    }
}
