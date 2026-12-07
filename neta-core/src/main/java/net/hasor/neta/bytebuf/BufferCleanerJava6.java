/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;

/**
 * Allows to free direct {@link ByteBuffer} by using Cleaner.
 * For more details see <a href="https://github.com/netty/netty/issues/2604">#2604</a>.
 * @author netty ,reference io.netty.util.internal.CleanerJava6
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
final class BufferCleanerJava6 extends BufferCleaner {
    private static final long   CLEANER_FIELD_OFFSET;
    private static final Method CLEAN_METHOD;
    private static final Field  CLEANER_FIELD;
    private static final Method UNSAFE_GET_OBJECT;

    static {
        long fieldOffset = -1;
        Method clean = null;
        Field cleanerField = null;
        Method unsafeGetObject = null;
        Method unsafeObjFieldOffset = null;

        try {
            unsafeGetObject = UNSAFE_CLASS.getMethod("getObject", Object.class, long.class);
            unsafeGetObject.setAccessible(true);
            unsafeObjFieldOffset = UNSAFE_CLASS.getMethod("objectFieldOffset", Field.class);
            unsafeObjFieldOffset.setAccessible(true);
        } catch (Exception e) {
            unsafeGetObject = null;
            unsafeObjFieldOffset = null;
        }

        logger.debug("java.nio.ByteBuffer.cleaner(): unavailable");
        try {
            final Object cleaner;
            // Probe the actual direct-buffer class before cleaning application buffers.
            final ByteBuffer direct = ByteBuffer.allocateDirect(1);
            cleanerField = direct.getClass().getDeclaredField("cleaner");
            cleanerField.setAccessible(true);

            fieldOffset = (Long) unsafeObjFieldOffset.invoke(BufferCleaner.UNSAFE, cleanerField);
            cleaner = unsafeGetObject.invoke(BufferCleaner.UNSAFE, direct, fieldOffset);

            clean = cleaner.getClass().getDeclaredMethod("clean");
            clean.invoke(cleaner);
            logger.debug("java.nio.ByteBuffer.cleaner(): available");
        } catch (Throwable e) {
            // We don't have ByteBuffer.cleaner().
            fieldOffset = -1;
            clean = null;
            cleanerField = null;

            if (logger.isDebugEnabled()) {
                logger.warn("java.nio.ByteBuffer.cleaner(): unavailable", e);
            }
        }

        CLEANER_FIELD = cleanerField;
        CLEANER_FIELD_OFFSET = fieldOffset;
        CLEAN_METHOD = clean;
        UNSAFE_GET_OBJECT = unsafeGetObject;
    }

    static boolean isSupported() {
        return CLEANER_FIELD_OFFSET != -1 || CLEANER_FIELD != null;
    }

    @Override
    public void freeDirectBuffer(ByteBuffer buffer) {
        if (!buffer.isDirect()) {
            return;
        }

        try {
            final Object cleaner;
            if (CLEANER_FIELD_OFFSET == -1) {
                cleaner = CLEANER_FIELD.get(buffer);
            } else {
                cleaner = UNSAFE_GET_OBJECT.invoke(BufferCleaner.UNSAFE, buffer, CLEANER_FIELD_OFFSET);
            }

            if (cleaner != null) {
                CLEAN_METHOD.invoke(cleaner);
            }
        } catch (Throwable e) {
            rethrowCleanupFailure(e);
        }
    }
}
