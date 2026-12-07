/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.ref.RecycleObjectPool;
import net.hasor.neta.bytebuf.AbstractReferenceHolder;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Default implementation of a single HTTP header entry.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-10
 */
public class DefaultHttpHeaderEntry extends AbstractReferenceHolder {
    private static final RecycleObjectPool<DefaultHttpHeaderEntry> RECYCLER = new RecycleObjectPool<>(//
            DefaultHttpHeaderEntry::new, DefaultHttpHeaderEntry::resetRefCnt, DefaultHttpHeaderEntry::onRecycle);
    private              CharSequence                              name;
    private              CharSequence                              value;
    private              ByteBuf                                   source;
    private              int                                       nameOffset;
    private              int                                       nameLength;
    private              int                                       valueOffset;
    private              int                                       valueLength;
    private              boolean                                   sensitive;

    private DefaultHttpHeaderEntry() {
    }

    private void resetState() {
        this.name = null;
        this.value = null;
        this.source = null;
        this.nameOffset = 0;
        this.nameLength = 0;
        this.valueOffset = 0;
        this.valueLength = 0;
        this.sensitive = false;
    }

    private void onRecycle() {
        CharSequence name = this.name;
        CharSequence value = this.value;
        ByteBuf source = this.source;
        // A release callback can inspect this entry. Detach its old fields first.
        this.resetState();

        Throwable failure = HttpObjectCleanup.release(name, null);
        failure = HttpObjectCleanup.release(value, failure);
        if (source != null && !source.isFree()) {
            failure = HttpObjectCleanup.release(source, failure);
        }
        HttpObjectCleanup.rethrow(failure);
    }

    /**
     * Create a header entry.
     * @param name header name
     * @param value header value
     */
    public DefaultHttpHeaderEntry(String name, String value) {
        this(name, (CharSequence) value);
    }

    public DefaultHttpHeaderEntry(CharSequence name, CharSequence value) {
        this.initEntry(name, value);
    }

    static DefaultHttpHeaderEntry newEntry(CharSequence name, CharSequence value, boolean sensitive) {
        DefaultHttpHeaderEntry entry = RECYCLER.get();
        entry.initEntry(name, value);
        entry.sensitive = sensitive;
        return entry;
    }

    boolean isSensitive() {
        return this.sensitive;
    }

    void sensitive(boolean sensitive) {
        this.sensitive = sensitive;
    }

    // The store supplies its own retained reference when an unresolved field is exposed.
    static DefaultHttpHeaderEntry materializeDecodedEntry(ByteBuf source, int nameOffset, int nameLength, int valueOffset, int valueLength, String name, String value) {
        DefaultHttpHeaderEntry entry = RECYCLER.get();
        entry.name = name;
        entry.value = value;
        entry.source = source;
        entry.nameOffset = nameOffset;
        entry.nameLength = nameLength;
        entry.valueOffset = valueOffset;
        entry.valueLength = valueLength;
        return entry;
    }

    @Override
    public DefaultHttpHeaderEntry retain() {
        super.retain();
        return this;
    }

    @Override
    public DefaultHttpHeaderEntry retain(int increment) {
        super.retain(increment);
        return this;
    }

    private void initEntry(CharSequence name, CharSequence value) {
        if (StringUtils.isBlank(name)) {
            throw new IllegalArgumentException("name must not be empty");
        }
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }

        this.name = name;
        this.value = value;
        this.source = null;
        this.nameOffset = 0;
        this.nameLength = 0;
        this.valueOffset = 0;
        this.valueLength = 0;
    }

    /**
     * Return the header name.
     * @return header name
     */
    public String getName() {
        CharSequence current = this.name;
        if (current instanceof String) {
            return (String) current;
        }

        String resolved = current != null ? current.toString() : this.readSourceSlice(this.nameOffset, this.nameLength);
        this.name = resolved;
        if (this.value instanceof String) {
            this.releaseSourceIfResolved();
        }
        HttpCharSequences.release(current);
        return resolved;
    }

    /**
     * Return the header value.
     * @return header value
     */
    public String getValue() {
        CharSequence current = this.value;
        if (current instanceof String) {
            return (String) current;
        }

        String resolved = current != null ? current.toString() : this.readSourceSlice(this.valueOffset, this.valueLength);
        this.value = resolved;
        if (this.name instanceof String) {
            this.releaseSourceIfResolved();
        }
        HttpCharSequences.release(current);
        return resolved;
    }

    boolean matchesName(CharSequence headerName) {
        if (this.name == null && this.source != null) {
            return HttpCharSequences.equalsIgnoreCase(this.source, this.nameOffset, this.nameLength, headerName);
        }
        return HttpCharSequences.equalsIgnoreCase(this.name, headerName);
    }

    long parseLongValue() {
        if (this.value == null && this.source != null) {
            return HttpCharSequences.parseLong(this.source, this.valueOffset, this.valueLength);
        }
        return HttpCharSequences.parseLong(this.value);
    }

    boolean valueContainsTokenIgnoreCase(CharSequence expected) {
        if (this.value == null && this.source != null) {
            return HttpCharSequences.containsTokenIgnoreCase(this.source, this.valueOffset, this.valueLength, expected);
        }
        return HttpCharSequences.containsTokenIgnoreCase(this.value, expected);
    }

    @Override
    protected void deallocate() {
        if (this.getClass() == DefaultHttpHeaderEntry.class) {
            RECYCLER.recycle(this);
        } else {
            this.onRecycle();
        }
    }

    private String readSourceSlice(int offset, int length) {
        if (this.source == null || this.source.isFree()) {
            return "";
        }
        try {
            return this.source.getString(offset, length, StandardCharsets.ISO_8859_1);
        } catch (IllegalStateException e) {
            return "";
        }
    }

    private void releaseSourceIfResolved() {
        if (this.source == null) {
            return;
        }
        if (this.name instanceof String && this.value instanceof String) {
            ByteBuf source = this.source;
            this.source = null;
            this.nameOffset = 0;
            this.nameLength = 0;
            this.valueOffset = 0;
            this.valueLength = 0;
            source.release();
        }
    }
}
