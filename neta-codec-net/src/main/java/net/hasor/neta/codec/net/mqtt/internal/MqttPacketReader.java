/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.internal;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.net.mqtt.MqttException;

/**
 * Cursor over the variable header and payload of one fully received packet.
 * <p>
 * The buffer is read through absolute offsets only, so a packet that turns out
 * to be malformed leaves the reader index of the source untouched. A read that
 * would cross the end of the packet fails with a Malformed Packet exception, the
 * bytes of a packet never continue into the packet that follows it.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttPacketReader {
    private final ByteBuf buffer;
    private final int     end;
    private       int     position;

    /**
     * Creates a reader for a region of the buffer.
     * @param buffer source buffer
     * @param offset offset of the region, relative to the reader index
     * @param length length of the region
     */
    public MqttPacketReader(ByteBuf buffer, int offset, int length) {
        this.buffer = buffer;
        this.position = offset;
        this.end = offset + length;
    }

    /**
     * Returns the number of bytes left before the end of the packet.
     * @return the number of bytes left
     */
    public int remaining() {
        return this.end - this.position;
    }

    public int readVariableInteger() {
        var number = MqttVariableByteInteger.read(this.buffer, this.position, this.end);
        if (number == null) {
            throw MqttException.malformed("incomplete variable byte integer");
        }
        if (!number.isMinimal()) {
            throw MqttException.malformed("non-minimal property integer");
        }
        this.position += number.getSize();
        return number.getValue();
    }

    /** Restrict every property read to this section, even when payload bytes follow it. */
    public MqttPacketReader readSection() {
        int length = readVariableInteger();
        if (length > remaining()) {
            throw truncated(length);
        }
        MqttPacketReader section = new MqttPacketReader(this.buffer, this.position, length);
        this.position += length;
        return section;
    }

    /**
     * Reads one unsigned byte.
     * @return the value
     * @throws MqttException MALFORMED_PACKET when the packet ends before the byte
     */
    public int readUInt8() {
        if (this.position + 1 > this.end) {
            throw truncated(1);
        }

        return this.buffer.getUInt8(this.position++);
    }

    /**
     * Reads one unsigned 16-bit integer, big-endian.
     * @return the value
     * @throws MqttException MALFORMED_PACKET when the packet ends before the integer
     */
    public int readUInt16() {
        if (this.position + 2 > this.end) {
            throw truncated(2);
        }

        int value = this.buffer.getUInt16(this.position);
        this.position += 2;
        return value;
    }

    /**
     * Reads one unsigned 32-bit integer, big-endian.
     * @return the value
     * @throws MqttException MALFORMED_PACKET when the packet ends before the integer
     */
    public long readUInt32() {
        if (this.position + 4 > this.end) {
            throw truncated(4);
        }

        long value = this.buffer.getUInt32(this.position);
        this.position += 4;
        return value;
    }

    /**
     * Copies a range of bytes, for example Binary Data.
     * @param length number of bytes
     * @return the bytes
     * @throws MqttException MALFORMED_PACKET when the packet ends before the last byte
     */
    public byte[] readBytes(int length) {
        if (this.position + length > this.end) {
            throw truncated(length);
        }

        byte[] bytes = new byte[length];
        this.buffer.getBytes(this.position, bytes, 0, length);
        this.position += length;
        return bytes;
    }

    /**
     * Reads a UTF-8 Encoded String: a 16-bit byte length followed by the characters.
     * @return the text
     * @throws MqttException MALFORMED_PACKET when the length exceeds the packet, or the bytes are not a valid MQTT string
     */
    public String readUtf8() {
        byte[] bytes = readBytes(readUInt16());
        return MqttUtf8.decode(bytes, 0, bytes.length);
    }

    /**
     * Slices a range of bytes without copying.
     * @param length number of bytes
     * @return a slice that owns the storage it reads, to be released by its new owner
     * @throws MqttException MALFORMED_PACKET when the packet ends before the last byte
     */
    public ByteBuf readSlice(int length) {
        if (this.position + length > this.end) {
            throw truncated(length);
        }

        ByteBuf slice = this.buffer.slice(this.position, length);
        this.position += length;
        return slice;
    }

    /**
     * Fails when bytes are left over after the last expected field.
     * @param packet name of the packet type, used in the exception message
     * @throws MqttException MALFORMED_PACKET when bytes are left
     */
    public void expectConsumed(String packet) {
        if (this.position != this.end) {
            throw MqttException.malformed(packet + " packet has " + remaining() + " unexpected trailing byte(s)");
        }
    }

    private MqttException truncated(int length) {
        return MqttException.malformed("packet is truncated: " + remaining() + " byte(s) left, " + length + " needed");
    }
}
