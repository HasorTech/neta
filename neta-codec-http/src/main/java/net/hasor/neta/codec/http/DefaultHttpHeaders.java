/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.*;
import java.util.function.BiConsumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Stores HTTP fields as strings, decoded byte ranges, or independently owned entries.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-10
 */
public class DefaultHttpHeaders extends AbstractHttpObject<HttpHeaders> implements HttpHeaders {
    private final HeaderEntryStore entries;

    /**
     * Create an empty header block.
     */
    public DefaultHttpHeaders() {
        this(new HeaderEntryStore(8));
    }

    DefaultHttpHeaders(HeaderEntryStore entries) {
        this.entries = entries != null ? entries : new HeaderEntryStore();
    }

    static DefaultHttpHeaders mergeInitialHeaders(HttpHeaders[] blocks) {
        DefaultHttpHeaders merged = new DefaultHttpHeaders();
        if (blocks == null) {
            return merged;
        }

        for (HttpHeaders block : blocks) {
            if (block instanceof TrailerHttpHeaders) {
                continue;
            }

            if (block != null && block.isBad()) {
                merged.markBad(block.badReason());
            }
            merged.appendHeaders(block);
        }

        return merged;
    }

    @Override
    protected HttpHeaders self() {
        return this;
    }

    /**
     * Release header entries and associated state.
     */
    @Override
    public void release() {
        this.resetHttpObjectState();
        this.entries.release();
    }

    // write

    public DefaultHttpHeaders addHeader(String name, String value) {
        return this.addHeader(name, (CharSequence) value);
    }

    public DefaultHttpHeaders addHeader(CharSequence name, CharSequence value) {
        return this.addField(name, value, false);
    }

    @Override
    public DefaultHttpHeaders addHeader(String name, String value, boolean sensitive) {
        return this.addField(name, value, sensitive);
    }

    private DefaultHttpHeaders addField(CharSequence name, CharSequence value, boolean sensitive) {
        if (name == null) {
            throw new IllegalArgumentException("name must not be empty");
        }
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }

        if (name instanceof String textName && value instanceof String textValue && StringUtils.isNotBlank(textName)) {
            this.entries.addStrings(textName, textValue, sensitive);
            return this;
        }

        DefaultHttpHeaderEntry entry = DefaultHttpHeaderEntry.newEntry(name, value, sensitive);
        this.entries.add(entry);
        return this;
    }

    public void addHeaderEntry(DefaultHttpHeaderEntry header) {
        if (header != null) {
            this.entries.add(header);
        }
    }

    // Borrow the scanner view; the store groups ownership for all rows using it.
    void addDecodedHeader(ByteBuf source, int nameOffset, int nameLength, int valueOffset, int valueLength) {
        this.entries.addDecoded(source, nameOffset, nameLength, valueOffset, valueLength);
    }

    DefaultHttpHeaders appendOrTransferHeaders(HttpHeaders headers) {
        if (headers == null || headers.headerSize() == 0) {
            return this;
        }
        if (headers instanceof DefaultHttpHeaders source && source != this) {
            if (source.entries.isEmpty()) {
                return this;
            }

            if (source.isBad()) {
                this.setBadState(source.badReason());
            }
            this.entries.transferFrom(source.entries);
            return this;
        }

        return this.appendHeaders(headers);
    }

    public DefaultHttpHeaders appendHeaders(HttpHeaders headers) {
        if (headers == null || headers.headerSize() == 0) {
            return this;
        }

        DefaultHttpHeaders source = defaultHeaderBlock(headers);
        if (source != null && source != this) {
            this.entries.ensureAppendCapacity(source.entries.size());
            source.entries.forEachHeader((name, value, sensitive) -> this.entries.add(DefaultHttpHeaderEntry.newEntry(name, value, sensitive)));
        } else {
            // Self-append and custom views can alias this collection; commit after enumeration.
            List<DefaultHttpHeaderEntry> copies = new ArrayList<>(headers.headerSize());
            Throwable failure = null;

            try {
                headers.forEachHeader((name, value, sensitive) -> copies.add(DefaultHttpHeaderEntry.newEntry(name, value, sensitive)));
                this.entries.addAll(copies);
                copies.clear();
            } catch (RuntimeException | Error error) {
                failure = error;
            }
            for (DefaultHttpHeaderEntry entry : copies)
                failure = HttpObjectCleanup.release(entry, failure);
            HttpObjectCleanup.rethrow(failure);
        }

        return this;
    }

    public DefaultHttpHeaders setHeader(String name, String value) {
        if (StringUtils.isEmpty(name)) {
            throw new IllegalArgumentException("name must not be empty");
        }
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }

        return this.changeHeader(name, value);
    }

    public DefaultHttpHeaders clearHeader() {
        this.release();
        return this;
    }

    public DefaultHttpHeaders removeHeader(String name) {
        if (name == null) {
            return this;
        }

        return this.changeHeader(name, null);
    }

    private DefaultHttpHeaders changeHeader(String name, String value) {
        DefaultHttpHeaderEntry first = null;
        DefaultHttpHeaderEntry replacement = null;
        List<DefaultHttpHeaderEntry> remaining = null;
        Throwable failure = null;

        try {
            for (int i = this.entries.size() - 1; i >= 0; i--) {
                if (!this.entries.matchesName(i, name)) {
                    continue;
                }

                DefaultHttpHeaderEntry entry = this.entries.get(i);
                if (first == null) {
                    if (value != null) {
                        replacement = DefaultHttpHeaderEntry.newEntry(name, value, entry.isSensitive());
                        this.entries.set(i, replacement);
                    } else {
                        this.entries.remove(i);
                    }
                    first = entry;
                } else {
                    if (replacement != null && entry.isSensitive()) {
                        replacement.sensitive(true);
                    }
                    if (remaining == null) {
                        remaining = new ArrayList<>(2);
                    }
                    remaining.add(entry);
                    this.entries.remove(i);
                }
            }
            if (first == null && value != null) {
                this.addHeader(name, value);
            }
        } catch (RuntimeException | Error error) {
            failure = error;
        }

        // Callbacks may clear/refill this block; the old matches are no longer reachable from it.
        failure = HttpObjectCleanup.release(first, failure);
        if (remaining != null) {
            for (DefaultHttpHeaderEntry entry : remaining)
                failure = HttpObjectCleanup.release(entry, failure);
        }
        HttpObjectCleanup.rethrow(failure);
        return this;
    }

    // read

    @Override
    public List<String> getValues(String name) {
        if (name == null) {
            return Collections.emptyList();
        }

        String first = null;
        List<String> result = null;

        for (int i = 0; i < this.entries.size(); i++) {
            if (this.entries.matchesName(i, name)) {
                if (first == null) {
                    first = this.entries.getValue(i);
                } else {
                    if (result == null) {
                        result = new ArrayList<>(4);
                        result.add(first);
                    }
                    result.add(this.entries.getValue(i));
                }
            }
        }

        if (result != null) {
            return Collections.unmodifiableList(result);
        }

        return first == null ? Collections.emptyList() : Collections.singletonList(first);
    }

    @Override
    public String getString(String name) {
        return this.entries.findFirstValue(name);
    }

    @Override
    public int getInt(String name, int defaultValue) {
        String value = this.getString(name);
        if (value == null) {
            return defaultValue;
        }

        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    @Override
    public long getLong(String name, long defaultValue) {
        int index = this.entries.findFirstIndex(name);
        if (index >= 0) {
            try {
                return this.entries.parseLongValue(index);
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }
        return defaultValue;
    }

    @Override
    public boolean containsHeader(String name) {
        return this.entries.findFirstIndex(name) >= 0;
    }

    @Override
    public Set<String> headerNames() {
        if (this.entries.isEmpty()) {
            return Collections.emptySet();
        }

        Set<String> result = new LinkedHashSet<>(this.entries.size());
        for (int i = 0; i < this.entries.size(); i++) {
            result.add(this.entries.getName(i));
        }

        return Collections.unmodifiableSet(result);
    }

    @Override
    public int headerSize() {
        return this.entries.size();
    }

    @Override
    public void forEachHeader(HeaderConsumer consumer) {
        Objects.requireNonNull(consumer, "consumer");
        this.entries.forEachHeader(consumer);
    }

    long fieldCharactersWithOverhead(int overhead) {
        return this.entries.fieldCharactersWithOverhead(overhead);
    }

    void forEachWireField(BiConsumer<String, String> consumer) {
        this.entries.forEachWireField(consumer);
    }

    boolean containsFieldToken(String fieldName, String token) {
        return this.entries.containsToken(fieldName, token);
    }

    static DefaultHttpHeaders defaultHeaderBlock(HttpHeaders headers) {
        if (headers instanceof DefaultHttpHeaders) {
            return (DefaultHttpHeaders) headers;
        }
        if (headers instanceof DefaultFullHttpRequest) {
            return ((DefaultFullHttpRequest) headers).headerBlock();
        }
        if (headers instanceof DefaultFullHttpResponse) {
            return ((DefaultFullHttpResponse) headers).headerBlock();
        }

        return null;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "(streamId=" + this.streamId() + ", headers=" + this.entries.size() + ')';
    }
}
