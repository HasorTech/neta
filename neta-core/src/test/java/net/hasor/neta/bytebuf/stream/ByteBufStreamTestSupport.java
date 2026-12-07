/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.stream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufTestResources;

abstract class ByteBufStreamTestSupport {
    @org.junit.jupiter.api.extension.RegisterExtension
    public final ByteBufTestResources resources = new ByteBufTestResources();

    final ByteBuf makeBuf(byte... data) {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(data.length + 16);
        buf.writeBytes(data);
        buf.markWriter();
        return buf;
    }

    // readLine() tests — Delegates to ByteBuf.readLine()

    // skip / skipBytes tests

    // readBoolean / readChar / readShort / readFloat / readDouble / readLong

    // readMedium (int24)

    // readUnsignedByte / readUnsignedShort

    // readUTF — writes length-prefixed modified UTF-8

    // readFully edge cases

    // available() tracking

    // ByteBufOutputStream extended tests

    // Inter-op: write via OutputStream, read via InputStream
}
