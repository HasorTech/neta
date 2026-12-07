/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.function.ESupplier;
import net.hasor.cobble.logging.Logger;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.model.RaftWatchEvent;
import net.hasor.raft.model.RaftWatchKind;

/** Owns built-in KV state, its persisted format and subscriptions on one node. */
public final class RaftKeyValueStore {
    private static final Logger LOGGER          = Logger.getLogger(RaftKeyValueStore.class);
    private static final int    COMMAND_FORMAT  = 0x524B4301;
    private static final int    SNAPSHOT_FORMAT = 0x524B5301;
    private static final int    COMMAND_HEADER  = Integer.BYTES + Byte.BYTES;
    private static final byte   PUT             = 1;
    private static final byte   DELETE          = 2;
    private static final byte   READ_BARRIER    = 3;

    private       Map<String, byte[]>                                values   = new TreeMap<>();
    // Application and watch delivery run on the Raft thread. Closing a watch may run on any thread.
    private final Map<String, Map<Object, Consumer<RaftWatchEvent>>> watchers = new HashMap<>();

    public static byte[] putCommand(String key, byte[] value) {
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = keyBytes(key);
        long size = COMMAND_HEADER + Integer.BYTES + (long) keyBytes.length + value.length;
        if (size > RaftConstants.MAX_COMMAND) {
            throw new IllegalArgumentException("Encoded Raft KV command exceeds " + RaftConstants.MAX_COMMAND + " bytes");
        }

        return ByteBuffer.allocate((int) size).putInt(COMMAND_FORMAT).put(PUT).putInt(keyBytes.length).put(keyBytes).put(value).array();
    }

    public static byte[] deleteCommand(String key) {
        byte[] bytes = keyBytes(key);
        return ByteBuffer.allocate(COMMAND_HEADER + Integer.BYTES + bytes.length).putInt(COMMAND_FORMAT).put(DELETE).putInt(bytes.length).put(bytes).array();
    }

    public static byte[] readBarrier(String key) {
        validateKey(key);
        return ByteBuffer.allocate(COMMAND_HEADER).putInt(COMMAND_FORMAT).put(READ_BARRIER).array();
    }

    public static void validateKey(String key) {
        keyBytes(key);
    }

    private static byte[] keyBytes(String key) {
        int limit = RaftConstants.MAX_COMMAND - COMMAND_HEADER - Integer.BYTES;
        if (StringUtils.isEmpty(key) || key.length() > limit) {
            throw new IllegalArgumentException("Raft KV key must contain 1 to " + limit + " UTF-8 bytes");
        }

        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > limit || !key.equals(new String(bytes, StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("Raft KV key must contain 1 to " + limit + " valid UTF-8 bytes");
        }
        return bytes;
    }

    public void apply(long index, byte[] command) throws IOException {
        ByteBuffer input = ByteBuffer.wrap(command);
        if (input.remaining() < COMMAND_HEADER || input.getInt() != COMMAND_FORMAT) {
            throw new IOException("Invalid Raft KV command format");
        }

        byte kind = input.get();
        if (kind == PUT) {
            String key = readKey(input);
            byte[] value = new byte[input.remaining()];
            input.get(value);
            if (!Arrays.equals(values.put(key, value), value)) {
                publish(RaftWatchKind.PUT, index, key, value);
            }
        } else if (kind == DELETE) {
            String key = readKey(input);
            requireEnd(input);
            if (values.remove(key) != null) {
                publish(RaftWatchKind.DELETE, index, key, null);
            }
        } else if (kind == READ_BARRIER) {
            requireEnd(input);
        } else {
            throw new IOException("Unknown Raft KV command");
        }
    }

    public Optional<byte[]> get(String key) {
        byte[] value = values.get(key);
        return value == null ? Optional.empty() : Optional.of(value.clone());
    }

    public AutoCloseable watch(long index, String key, Consumer<RaftWatchEvent> listener) {
        Object registration = new Object();
        synchronized (watchers) {
            watchers.computeIfAbsent(key, ignored -> new LinkedHashMap<>()).put(registration, listener);
        }

        deliver(listener, new RaftWatchEvent(RaftWatchKind.INITIAL, key, index, values.get(key)));
        return () -> {
            synchronized (watchers) {
                Map<Object, Consumer<RaftWatchEvent>> active = watchers.get(key);
                if (active != null) {
                    active.remove(registration);
                    if (active.isEmpty()) {
                        watchers.remove(key);
                    }
                }
            }
        };
    }

    private void publish(RaftWatchKind kind, long index, String key, byte[] value) {
        List<Consumer<RaftWatchEvent>> listeners;
        synchronized (watchers) {
            Map<Object, Consumer<RaftWatchEvent>> active = watchers.get(key);
            if (active == null) {
                return;
            }
            listeners = List.copyOf(active.values());
        }
        RaftWatchEvent event = new RaftWatchEvent(kind, key, index, value);
        for (Consumer<RaftWatchEvent> listener : listeners) {
            deliver(listener, event);
        }
    }

    private void deliver(Consumer<RaftWatchEvent> listener, RaftWatchEvent event) {
        try {
            listener.accept(event);
        } catch (RuntimeException failure) {
            LOGGER.warn("Raft KV watch listener failed", failure);
        }
    }

    /** Freezes the map on the Raft thread. Stored value arrays are immutable. */
    ESupplier<byte[], Exception> captureSnapshot() {
        Map<String, byte[]> captured = new TreeMap<>(values);
        return () -> encodeSnapshot(captured);
    }

    /** Returns null when the snapshot exceeds the supported size. */
    public byte[] snapshot() {
        return encodeSnapshot(values);
    }

    private static byte[] encodeSnapshot(Map<String, byte[]> values) {
        long size = 2 * Integer.BYTES;
        for (var entry : values.entrySet()) {
            size += 2L * Integer.BYTES + entry.getKey().getBytes(StandardCharsets.UTF_8).length + entry.getValue().length;
            if (size > RaftConstants.MAX_SNAPSHOT) {
                return null;
            }
        }

        ByteBuffer output = ByteBuffer.allocate((int) size).putInt(SNAPSHOT_FORMAT).putInt(values.size());
        for (var entry : values.entrySet()) {
            byte[] key = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] value = entry.getValue();
            output.putInt(key.length).put(key).putInt(value.length).put(value);
        }
        return output.array();
    }

    public void restore(long index, byte[] snapshot) throws IOException {
        ByteBuffer input = ByteBuffer.wrap(snapshot);
        if (input.remaining() < 2 * Integer.BYTES || input.getInt() != SNAPSHOT_FORMAT) {
            throw new IOException("Invalid Raft KV snapshot format");
        }
        int count = input.getInt();
        if (count < 0 || count > input.remaining() / (2 * Integer.BYTES + 1)) {
            throw new IOException("Invalid Raft KV snapshot entry count");
        }

        Map<String, byte[]> restored = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            String key = readKey(input);
            byte[] value = readBytes(input);
            if (restored.putIfAbsent(key, value) != null) {
                throw new IOException("Duplicate key in Raft KV snapshot");
            }
        }
        requireEnd(input);
        values = restored;

        List<String> watchedKeys;
        synchronized (watchers) {
            watchedKeys = List.copyOf(watchers.keySet());
        }
        for (String key : watchedKeys) {
            publish(RaftWatchKind.SNAPSHOT, index, key, values.get(key));
        }
    }

    private static String readKey(ByteBuffer input) throws IOException {
        byte[] bytes = readBytes(input);
        String key = new String(bytes, StandardCharsets.UTF_8);
        if (StringUtils.isEmpty(key) || !Arrays.equals(bytes, key.getBytes(StandardCharsets.UTF_8))) {
            throw new IOException("Invalid UTF-8 Raft KV key");
        }
        return key;
    }

    private static byte[] readBytes(ByteBuffer input) throws IOException {
        if (input.remaining() < Integer.BYTES) {
            throw new IOException("Missing Raft KV field length");
        }
        int length = input.getInt();
        if (length < 0 || length > input.remaining()) {
            throw new IOException("Invalid Raft KV field length");
        }
        byte[] field = new byte[length];
        input.get(field);
        return field;
    }

    private static void requireEnd(ByteBuffer input) throws IOException {
        if (input.hasRemaining()) {
            throw new IOException("Unexpected trailing Raft KV data");
        }
    }

    public void close() {
        values.clear();
        synchronized (watchers) {
            watchers.clear();
        }
    }
}
