/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * Provides fast byte-array access for primitive reads/writes.
 * <p>
 * JDK 17 VarHandles keep the heap-array hot paths fast without relying on
 * internal JDK APIs.
 * Each access selects the byte order requested by the buffer.
 * @author Generated for performance optimization
 * @version : 2024-01-01
 */
final class UnsafeMemory {
    static final         boolean   HAS_FAST_ARRAY_ACCESS = true;
    private static final VarHandle SHORT_BE              = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle SHORT_LE              = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle INT_BE                = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle INT_LE                = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_BE               = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONG_LE               = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private UnsafeMemory() {
    }

    static short getInt16(byte[] arr, int idx, boolean bigEndian) {
        return (short) (bigEndian ? SHORT_BE : SHORT_LE).get(arr, idx);
    }

    static void putInt16(byte[] arr, int idx, short val, boolean bigEndian) {
        (bigEndian ? SHORT_BE : SHORT_LE).set(arr, idx, val);
    }

    static int getInt32(byte[] arr, int idx, boolean bigEndian) {
        return (int) (bigEndian ? INT_BE : INT_LE).get(arr, idx);
    }

    static void putInt32(byte[] arr, int idx, int val, boolean bigEndian) {
        (bigEndian ? INT_BE : INT_LE).set(arr, idx, val);
    }

    static void putUInt32(byte[] arr, int idx, long val, boolean bigEndian) {
        putInt32(arr, idx, (int) val, bigEndian);
    }

    static long getInt64(byte[] arr, int idx, boolean bigEndian) {
        return (long) (bigEndian ? LONG_BE : LONG_LE).get(arr, idx);
    }

    static void putInt64(byte[] arr, int idx, long val, boolean bigEndian) {
        (bigEndian ? LONG_BE : LONG_LE).set(arr, idx, val);
    }
}
