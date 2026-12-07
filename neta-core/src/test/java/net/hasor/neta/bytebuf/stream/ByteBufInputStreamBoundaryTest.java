/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.stream;
import java.io.EOFException;
import java.io.IOException;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ByteBufInputStreamBoundaryTest extends ByteBufStreamBoundaryTestSupport {
    @Test
    public void testEOF_readBoolean() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readBoolean();
        });
    }

    @Test
    public void testEOF_readByte() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readByte();
        });
    }

    @Test
    public void testEOF_readUnsignedByte() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readUnsignedByte();
        });
    }

    @Test
    public void testEOF_readChar() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readChar();
        });
    }

    @Test
    public void testEOF_readShort() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readShort();
        });
    }

    @Test
    public void testEOF_readUnsignedShort() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readUnsignedShort();
        });
    }

    @Test
    public void testEOF_readInt() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readInt();
        });
    }

    @Test
    public void testEOF_readLong() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readLong();
        });
    }

    @Test
    public void testEOF_readFloat() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readFloat();
        });
    }

    @Test
    public void testEOF_readDouble() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readDouble();
        });
    }

    @Test
    public void testEOF_readFully() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            emptyInput().readFully(new byte[4]);
        });
    }

    @Test
    public void testEOF_readShort_partialData() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            // Only 1 byte available but short needs 2
            inputWithBytes(1).readShort();
        });
    }

    @Test
    public void testEOF_readInt_partialData() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            // Only 2 bytes available but int needs 4
            inputWithBytes(2).readInt();
        });
    }

    @Test
    public void testEOF_readLong_partialData() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            // Only 4 bytes available but long needs 8
            inputWithBytes(4).readLong();
        });
    }

    @Test
    public void testEOF_readFully_partialData() throws IOException {
        Assertions.assertThrows(EOFException.class, () -> {
            // Only 2 bytes available but need 4
            inputWithBytes(2).readFully(new byte[4]);
        });
    }

    @Test
    public void testInputStream_readInt_success() throws IOException {
        ByteBufInputStream in = inputWithBytes(8);
        // Should not throw
        in.readInt();
        in.readInt();
    }

    @Test
    public void testInputStream_readByte_success() throws IOException {
        ByteBufInputStream in = inputWithBytes(1);
        byte val = in.readByte();
        assert val == 0;
    }

    @Test
    public void testInputStream_readFully_success() throws IOException {
        ByteBufInputStream in = inputWithBytes(4);
        byte[] result = new byte[4];
        in.readFully(result);
        assert result[0] == 0 && result[1] == 1 && result[2] == 2 && result[3] == 3;
    }
}
