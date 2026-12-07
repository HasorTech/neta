/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.BiConsumer;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.ref.RecycleObjectPool;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Compact, growable storage for HTTP header entries.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-22
 */
final class HeaderEntryStore extends AbstractList<DefaultHttpHeaderEntry> implements RandomAccess {
    private static final int                        STRING_FIELD           = -1;
    private static final int                        SENSITIVE_STRING_FIELD = -2;
    private static final RecycleObjectPool<Storage> RECYCLER               = new RecycleObjectPool<>(Storage::new, Storage::acquire, Storage::recycle, Storage::retainedWeight, 32 * 1024, 256 * 1024);
    private              Storage                    storage;
    private final        int                        initialCapacity;

    HeaderEntryStore() {
        this(0);
    }

    HeaderEntryStore(int initialCapacity) {
        if (initialCapacity < 0) {
            throw new IllegalArgumentException("initialCapacity: " + initialCapacity);
        }
        this.initialCapacity = initialCapacity;
    }

    void ensureAppendCapacity(int additional) {
        if (additional <= 0) {
            return;
        }

        Storage s = this.storage;
        // Every row has four range slots. A recycled array can accept more rows without growing.
        if (s != null && s.ranges != null && additional <= (s.ranges.length >>> 2) - s.used) {
            return;
        }

        long required = (long) this.size() + additional;
        if (required > Integer.MAX_VALUE / 4) {
            throw new OutOfMemoryError("Too many header entries");
        }

        this.ensureCapacity((int) required);
    }

    private void ensureCapacity(int required) {
        if (required > Integer.MAX_VALUE / 4) {
            throw new OutOfMemoryError("Too many header entries");
        }
        if (required == 0) {
            return;
        }

        if (this.storage == null) {
            this.storage = RECYCLER.get();
            required = Math.max(required, this.initialCapacity);
        }
        this.storage.ensureCapacity(required);
    }

    @Override
    public int size() {
        return this.storage == null ? 0 : this.storage.used;
    }

    @Override
    public DefaultHttpHeaderEntry get(int index) {
        Objects.checkIndex(index, this.size());
        Storage s = this.storage;
        int data = index * 3;
        int range = index * 4;
        if (s.ranges[range + 1] == 0) {
            return (DefaultHttpHeaderEntry) s.data[data];
        }
        int kind = s.ranges[range + 1];
        if (kind < 0) {
            DefaultHttpHeaderEntry entry = DefaultHttpHeaderEntry.newEntry((String) s.data[data], (String) s.data[data + 1], kind == SENSITIVE_STRING_FIELD);
            this.setEntry(index, entry);
            return entry;
        }

        // Acquire the exposed entry's reference before retiring the raw row.
        ByteBuf source = (ByteBuf) s.data[data + 2];
        if (source != null) {
            source.retain();
        }
        DefaultHttpHeaderEntry entry;
        try {
            entry = DefaultHttpHeaderEntry.materializeDecodedEntry(source, s.ranges[range], s.ranges[range + 1], s.ranges[range + 2], s.ranges[range + 3], (String) s.data[data], (String) s.data[data + 1]);
        } catch (RuntimeException | Error e) {
            if (source != null) {
                source.release();
            }
            throw e;
        }

        s.data[data] = entry;
        s.data[data + 1] = null;
        s.data[data + 2] = null;
        s.ranges[range + 1] = 0;
        s.hasEntries = true;
        if (source != null) {
            int expectedModCount = this.modCount;
            s.releaseSource(source);
            // Releasing a user-provided source can re-enter and replace this row.
            if (this.storage != s || this.modCount != expectedModCount || s.data[data] != entry) {
                throw new ConcurrentModificationException("Header entry retired during materialization");
            }
        }
        return entry;
    }

    @Override
    public boolean add(DefaultHttpHeaderEntry entry) {
        this.ensureAppendCapacity(1);
        this.setEntry(this.storage.used++, entry);
        this.modCount++;
        return true;
    }

    @Override
    public void add(int index, DefaultHttpHeaderEntry entry) {
        this.checkPosition(index);
        this.ensureAppendCapacity(1);
        Storage s = this.storage;
        int moving = s.used - index;
        System.arraycopy(s.data, index * 3, s.data, (index + 1) * 3, moving * 3);
        System.arraycopy(s.ranges, index * 4, s.ranges, (index + 1) * 4, moving * 4);
        this.setEntry(index, entry);
        s.used++;
        this.modCount++;
    }

    @Override
    public DefaultHttpHeaderEntry set(int index, DefaultHttpHeaderEntry entry) {
        DefaultHttpHeaderEntry previous = this.get(index);
        this.setEntry(index, entry);
        if (previous != entry) {
            this.storage.ranges[index * 4]++;
        }
        return previous;
    }

    @Override
    public DefaultHttpHeaderEntry remove(int index) {
        DefaultHttpHeaderEntry previous = this.get(index);
        Storage s = this.storage;
        int moving = --s.used - index;
        System.arraycopy(s.data, (index + 1) * 3, s.data, index * 3, moving * 3);
        System.arraycopy(s.ranges, (index + 1) * 4, s.ranges, index * 4, moving * 4);
        Arrays.fill(s.data, s.used * 3, (s.used + 1) * 3, null);
        this.modCount++;
        return previous;
    }

    @Override
    public void clear() {
        Storage previous = this.storage;
        this.storage = null;
        this.modCount++;
        if (previous != null) {
            RECYCLER.recycle(previous);
        }
    }

    @Override
    public boolean addAll(int index, Collection<? extends DefaultHttpHeaderEntry> entries) {
        this.checkPosition(index);
        Object[] incoming = entries.toArray();
        if (incoming.length == 0) {
            return false;
        }

        this.ensureAppendCapacity(incoming.length);
        Storage s = this.storage;
        int moving = s.used - index;
        System.arraycopy(s.data, index * 3, s.data, (index + incoming.length) * 3, moving * 3);
        System.arraycopy(s.ranges, index * 4, s.ranges, (index + incoming.length) * 4, moving * 4);
        for (int i = 0; i < incoming.length; i++) {
            this.setEntry(index + i, (DefaultHttpHeaderEntry) incoming[i]);
        }
        s.used += incoming.length;
        this.modCount++;
        return true;
    }

    @Override
    public boolean addAll(Collection<? extends DefaultHttpHeaderEntry> entries) {
        if (entries instanceof HeaderEntryStore source && entries != this) {
            int incoming = source.size();
            this.ensureAppendCapacity(incoming);
            for (int i = 0; i < incoming; i++) {
                this.add(source.get(i));
            }

            return incoming != 0;
        }
        return this.addAll(this.size(), entries);
    }

    // Immutable strings need no source ownership or entry until a caller asks for the entry itself.
    void addStrings(String name, String value, boolean sensitive) {
        this.ensureAppendCapacity(1);
        Storage s = this.storage;
        int index = s.used++;
        int data = index * 3;
        s.data[data] = name;
        s.data[data + 1] = value;
        s.data[data + 2] = null;
        int range = index * 4;
        s.ranges[range] = 0;
        s.ranges[range + 1] = sensitive ? SENSITIVE_STRING_FIELD : STRING_FIELD;
        if (s.stringCharacters >= 0) {
            s.stringCharacters += (long) name.length() + value.length();
        }
        this.modCount++;
    }

    private long stringCharacters() {
        return this.storage == null ? 0 : this.storage.stringCharacters;
    }

    long fieldCharactersWithOverhead(int overhead) {
        long length = this.stringCharacters();
        if (length >= 0) {
            return length + (long) this.size() * overhead;
        }

        length = 0;
        for (DefaultHttpHeaderEntry entry : this) {
            length += (long) entry.getName().length() + entry.getValue().length() + overhead;
        }
        return length;
    }

    void forEachWireField(BiConsumer<String, String> consumer) {
        if (this.stringCharacters() >= 0) {
            int expectedRevision = this.modCount;
            for (int i = 0; i != this.size(); i++) {
                if (this.modCount != expectedRevision) {
                    throw new ConcurrentModificationException();
                }
                if (this.stringCharacters() >= 0) {
                    consumer.accept(this.getName(i), this.getValue(i));
                } else {
                    // A previous field's write can re-enter and replace a later entry.
                    DefaultHttpHeaderEntry entry = this.get(i);
                    consumer.accept(entry.getName(), entry.getValue());
                }
            }
            return;
        }

        for (DefaultHttpHeaderEntry entry : this) {
            consumer.accept(entry.getName(), entry.getValue());
        }
    }

    // The caller lends a stable view; this store owns one reference per distinct view.
    void addDecoded(ByteBuf source, int nameOffset, int nameLength, int valueOffset, int valueLength) {
        boolean invalidNameSource = source == null || nameOffset < 0 || nameLength <= 0;
        if (invalidNameSource || valueOffset < 0 || valueLength < 0) {
            throw new IllegalArgumentException("Invalid decoded header range");
        }

        this.ensureAppendCapacity(1);
        Storage s = this.storage;
        s.appendSource(source);
        s.stringCharacters = -1;
        int data = s.used * 3;
        int range = s.used * 4;
        s.data[data] = null;
        s.data[data + 1] = valueLength == 0 ? "" : null;
        s.data[data + 2] = source;
        s.ranges[range] = nameOffset;
        s.ranges[range + 1] = nameLength;
        s.ranges[range + 2] = valueOffset;
        s.ranges[range + 3] = valueLength;
        s.used++;
        this.modCount++;
    }

    int findFirstIndex(String name) {
        Storage s = this.storage;
        if (name == null || s == null) {
            return -1;
        }
        if (!s.hasEntries) {
            return s.findFirstDecodedIndex(name);
        }

        for (int i = 0; i < s.used; i++) {
            if (this.matchesName(i, name)) {
                return i;
            }
        }

        return -1;
    }

    String findFirstValue(String name) {
        Storage s = this.storage;
        if (name == null || s == null) {
            return null;
        }
        if (!s.hasEntries) {
            int index = s.findFirstDecodedIndex(name);
            return index >= 0 ? s.readValue(index * 3, index * 4) : null;
        }

        for (int i = 0, data = 0, range = 0; i < s.used; i++, data += 3, range += 4) {
            if (s.ranges[range + 1] == 0) {
                DefaultHttpHeaderEntry entry = (DefaultHttpHeaderEntry) s.data[data];
                if (entry.matchesName(name)) {
                    return entry.getValue();
                }
            } else {
                String resolved = (String) s.data[data];
                if (resolved != null ? HttpCharSequences.equalsIgnoreCase(resolved, name) : HttpCharSequences.equalsIgnoreCase((ByteBuf) s.data[data + 2], s.ranges[range], s.ranges[range + 1], name)) {
                    return s.readValue(data, range);
                }
            }
        }

        return null;
    }

    boolean containsToken(String name, String token) {
        for (int i = 0; i < this.size(); i++) {
            if (this.matchesName(i, name) && this.get(i).valueContainsTokenIgnoreCase(token)) {
                return true;
            }
        }
        return false;
    }

    boolean matchesName(int index, String name) {
        Storage s = this.storage;
        int range = index * 4;
        int data = index * 3;
        if (s.ranges[range + 1] == 0) {
            return ((DefaultHttpHeaderEntry) s.data[data]).matchesName(name);
        }

        String resolved = (String) s.data[data];
        return resolved != null ? HttpCharSequences.equalsIgnoreCase(resolved, name) : HttpCharSequences.equalsIgnoreCase((ByteBuf) s.data[data + 2], s.ranges[range], s.ranges[range + 1], name);
    }

    String getName(int index) {
        Storage s = this.storage;
        int data = index * 3;
        int range = index * 4;
        if (s.ranges[range + 1] == 0) {
            return ((DefaultHttpHeaderEntry) s.data[data]).getName();
        }

        String value = (String) s.data[data];
        if (value == null) {
            value = readSource((ByteBuf) s.data[data + 2], s.ranges[range], s.ranges[range + 1]);
            s.data[data] = value;
            s.releaseResolvedSource(data);
        }
        return value;
    }

    private boolean isSensitive(int index) {
        return this.storage.ranges[index * 4 + 1] == 0 && ((DefaultHttpHeaderEntry) this.storage.data[index * 3]).isSensitive();
    }

    void forEachHeader(HttpHeaders.HeaderConsumer consumer) {
        Storage expected = this.storage;
        if (expected == null) {
            return;
        }

        int expectedModCount = this.modCount;
        for (int i = 0; i < expected.used; i++) {
            int range = i * 4;
            int kind = expected.ranges[range + 1];
            if (kind < 0) {
                int revision = expected.ranges[range];
                int data = i * 3;
                consumer.accept((String) expected.data[data], (String) expected.data[data + 1], kind == SENSITIVE_STRING_FIELD);
                // Exposing the entry preserves the revision. List.set changes it without changing the size.
                if (this.storage != expected || this.modCount != expectedModCount || expected.ranges[range] != revision) {
                    throw new ConcurrentModificationException("Header field changed during enumeration");
                }
                continue;
            }

            Object entry = kind == 0 ? this.get(i) : null;
            String name = this.getName(i);
            this.checkFieldUnchanged(expected, expectedModCount, i, entry);
            String value = this.getValue(i);
            this.checkFieldUnchanged(expected, expectedModCount, i, entry);
            consumer.accept(name, value, this.isSensitive(i));
            this.checkFieldUnchanged(expected, expectedModCount, i, entry);
        }
    }

    private void checkFieldUnchanged(Storage expected, int expectedModCount, int index, Object entry) {
        // List.set is nonstructural, but replacing the current row also invalidates its tuple.
        if (this.storage != expected || this.modCount != expectedModCount || (entry == null ? expected.ranges[index * 4 + 1] == 0 : expected.data[index * 3] != entry)) {
            throw new ConcurrentModificationException("Header field changed during enumeration");
        }
    }

    String getValue(int index) {
        Storage s = this.storage;
        int data = index * 3;
        int range = index * 4;
        if (s.ranges[range + 1] == 0) {
            return ((DefaultHttpHeaderEntry) s.data[data]).getValue();
        }

        return s.readValue(data, range);
    }

    long parseLongValue(int index) {
        Storage s = this.storage;
        int range = index * 4;
        int data = index * 3;
        if (s.ranges[range + 1] == 0) {
            return ((DefaultHttpHeaderEntry) s.data[data]).parseLongValue();
        }

        String value = (String) s.data[data + 1];
        return value != null ? HttpCharSequences.parseLong(value) : HttpCharSequences.parseLong((ByteBuf) s.data[data + 2], s.ranges[range + 2], s.ranges[range + 3]);
    }

    void transferFrom(HeaderEntryStore source) {
        if (source == this) {
            throw new IllegalArgumentException("Cannot transfer a store to itself");
        }

        int incoming = source.size();
        if (incoming == 0) {
            return;
        }
        if (this.storage == null) {
            this.storage = source.storage;
            source.storage = null;
            this.modCount++;
            source.modCount++;
            return;
        }

        this.ensureAppendCapacity(incoming);
        Storage target = this.storage;
        Storage from = source.storage;
        target.ensureSourceCapacity(target.extraUsed + from.extraUsed + (from.source == null ? 0 : 1));
        target.adoptSources(from);

        System.arraycopy(from.data, 0, target.data, target.used * 3, incoming * 3);
        System.arraycopy(from.ranges, 0, target.ranges, target.used * 4, incoming * 4);
        target.used += incoming;
        target.hasEntries |= from.hasEntries;
        target.stringCharacters = target.stringCharacters < 0 || from.stringCharacters < 0 ? -1 : target.stringCharacters + from.stringCharacters;
        this.modCount++;
        source.clear();
    }

    // Unlike List.clear(), terminal ownership release also releases exposed entries.
    void release() {
        Storage s = this.storage;
        this.storage = null;
        this.modCount++;
        if (s == null) {
            return;
        }

        Throwable failure = null;
        if (s.hasEntries) {
            for (int i = 0; i < s.used; i++) {
                int data = i * 3;
                if (s.ranges[i * 4 + 1] == 0) {
                    Object entry = s.data[data];
                    s.data[data] = null;
                    failure = HttpObjectCleanup.release(entry, failure);
                }
            }
        }

        try {
            RECYCLER.recycle(s);
        } catch (RuntimeException | Error error) {
            failure = HttpObjectCleanup.merge(failure, error);
        }
        HttpObjectCleanup.rethrow(failure);
    }

    private void setEntry(int index, DefaultHttpHeaderEntry entry) {
        int data = index * 3;
        this.storage.data[data] = entry;
        this.storage.data[data + 1] = null;
        this.storage.data[data + 2] = null;
        this.storage.ranges[index * 4 + 1] = 0;
        this.storage.hasEntries = true;
        this.storage.stringCharacters = -1;
    }

    private void checkPosition(int index) {
        if (index < 0 || index > this.size()) {
            throw new IndexOutOfBoundsException("index: " + index);
        }
    }

    private static String readSource(ByteBuf source, int offset, int length) {
        if (source == null || source.isFree()) {
            return "";
        }
        try {
            return source.getString(offset, length, StandardCharsets.ISO_8859_1);
        } catch (IllegalStateException e) {
            return "";
        }
    }

    // Raw rows borrow from this block. Exposed entries acquire independent references.
    private static final class Storage {
        private Object[]  data;
        private int[]     ranges;
        private int       used;
        // Conservative until recycle, so removals need no extra accounting.
        private boolean   hasEntries;
        // A negative value means that exposed or byte-backed entries require ordinary sizing.
        private long      stringCharacters;
        private ByteBuf   source;
        private int       sourceUses;
        private ByteBuf[] extraSources;
        private int[]     extraUses;
        private int       extraUsed;
        private int       retainedWeight = 128;

        private int findFirstDecodedIndex(String name) {
            Object[] data = this.data;
            int[] ranges = this.ranges;
            int nameLength = name.length();

            for (int i = 0, dataIndex = 0, range = 0; i < this.used; i++, dataIndex += 3, range += 4) {
                String resolved = (String) data[dataIndex];
                if (resolved != null) {
                    if (HttpCharSequences.equalsIgnoreCase(resolved, name)) {
                        return i;
                    }
                } else if (ranges[range + 1] == nameLength && HttpCharSequences.equalsIgnoreCase((ByteBuf) data[dataIndex + 2], ranges[range], nameLength, name)) {
                    return i;
                }
            }

            return -1;
        }

        private String readValue(int data, int range) {
            String value = (String) this.data[data + 1];
            if (value == null) {
                value = readSource((ByteBuf) this.data[data + 2], this.ranges[range + 2], this.ranges[range + 3]);
                this.data[data + 1] = value;
                this.releaseResolvedSource(data);
            }
            return value;
        }

        private void releaseResolvedSource(int data) {
            if (this.data[data] != null && this.data[data + 1] != null && this.data[data + 2] != null) {
                ByteBuf source = (ByteBuf) this.data[data + 2];
                this.data[data + 2] = null;
                this.releaseSource(source);
            }
        }

        private void acquire() {
            this.used = 0;
        }

        private void recycle() {
            Throwable failure = this.releaseSources();
            if (this.data != null) {
                Arrays.fill(this.data, 0, this.used * 3, null);
            }
            this.used = 0;
            this.hasEntries = false;
            this.stringCharacters = 0;
            HttpObjectCleanup.rethrow(failure);
        }

        private int retainedWeight() {
            return this.retainedWeight;
        }

        private void updateRetainedWeight() {
            // Conservative capacity charge, including uncompressed references and object headers.
            long weight = 128L + (this.data == null ? 0 : this.data.length * 8L + this.ranges.length * 4L) + (this.extraSources == null ? 0 : 32L + this.extraSources.length * 12L);
            this.retainedWeight = (int) Math.min(Integer.MAX_VALUE, weight);
        }

        private void appendSource(ByteBuf source) {
            if (this.source == source) {
                this.sourceUses++;
            } else if (this.source == null && this.extraUsed == 0) {
                this.source = source.retain();
                this.sourceUses = 1;
            } else {
                this.addSource(source, 1, false);
            }
        }

        private boolean addSource(ByteBuf source, int uses, boolean owned) {
            if (this.source == source) {
                this.sourceUses += uses;
                return false;
            }
            if (this.source == null && this.extraUsed == 0) {
                this.source = owned ? source : source.retain();
                this.sourceUses = uses;
                return true;
            }

            int empty = -1;
            for (int i = 0; i < this.extraUsed; i++) {
                if (this.extraSources[i] == source) {
                    this.extraUses[i] += uses;
                    return false;
                }
                if (this.extraSources[i] == null) {
                    empty = i;
                }
            }
            if (this.source == null) {
                this.source = owned ? source : source.retain();
                this.sourceUses = uses;
                return true;
            }

            int index = empty >= 0 ? empty : this.extraUsed;
            this.ensureSourceCapacity(index + 1);
            this.extraSources[index] = owned ? source : source.retain();
            this.extraUses[index] = uses;
            this.extraUsed = Math.max(this.extraUsed, index + 1);
            return true;
        }

        private void releaseSource(ByteBuf source) {
            if (this.source == source) {
                if (--this.sourceUses == 0) {
                    this.source = null;
                    source.release();
                }
                return;
            }

            for (int i = 0; i < this.extraUsed; i++) {
                if (this.extraSources[i] == source) {
                    if (--this.extraUses[i] == 0) {
                        this.extraSources[i] = null;
                        source.release();
                    }
                    return;
                }
            }
            throw new IllegalStateException("Header source is not owned");
        }

        private Throwable releaseSources() {
            ByteBuf primary = this.source;
            this.source = null;
            this.sourceUses = 0;
            Throwable failure = null;
            if (primary != null && !primary.isFree()) {
                failure = HttpObjectCleanup.release(primary, failure);
            }
            for (int i = 0; i < this.extraUsed; i++) {
                ByteBuf extra = this.extraSources[i];
                this.extraSources[i] = null;
                this.extraUses[i] = 0;
                if (extra != null && !extra.isFree()) {
                    failure = HttpObjectCleanup.release(extra, failure);
                }
            }
            this.extraUsed = 0;
            return failure;
        }

        private void adoptSources(Storage from) {
            // Surplus references stay with the old storage until rows and owners are committed.
            if (from.source != null && this.addSource(from.source, from.sourceUses, true)) {
                from.source = null;
                from.sourceUses = 0;
            }
            for (int i = 0; i < from.extraUsed; i++) {
                if (from.extraSources[i] != null && this.addSource(from.extraSources[i], from.extraUses[i], true)) {
                    from.extraSources[i] = null;
                    from.extraUses[i] = 0;
                }
            }
        }

        private void ensureSourceCapacity(int required) {
            int capacity = ArrayUtils.getLength(this.extraSources);
            if (required <= capacity) {
                return;
            }

            int next = Math.max(required, Math.max(2, capacity * 2));
            ByteBuf[] sources = this.extraSources == null ? new ByteBuf[next] : Arrays.copyOf(this.extraSources, next);
            int[] uses = this.extraUses == null ? new int[next] : Arrays.copyOf(this.extraUses, next);
            this.extraSources = sources;
            this.extraUses = uses;
            this.updateRetainedWeight();
        }

        private void ensureCapacity(int required) {
            int capacity = ArrayUtils.getLength(this.data) / 3;
            if (required <= capacity) {
                return;
            }

            int next = Math.max(required, Math.min(Integer.MAX_VALUE / 4, Math.max(4, capacity * 2)));
            Object[] data = this.data == null ? new Object[next * 3] : Arrays.copyOf(this.data, next * 3);
            int[] ranges = this.ranges == null ? new int[next * 4] : Arrays.copyOf(this.ranges, next * 4);
            this.data = data;
            this.ranges = ranges;
            this.updateRetainedWeight();
        }
    }
}
