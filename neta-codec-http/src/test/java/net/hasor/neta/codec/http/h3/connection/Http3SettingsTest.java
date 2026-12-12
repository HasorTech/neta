/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3.connection;
import java.util.Map;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3Settings;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** {@link Http3Settings} 的默认值、保留标识和 SETTINGS 负载，见 RFC 9114 第 7.2.4 节和第 11.2.2 节。 */
public class Http3SettingsTest extends Http3CodecTestSupport {

    @Test
    public void testDefaultsAreProtocolDefaults() {
        Http3Settings settings = new Http3Settings();
        assertEquals(0L, settings.qpackMaxTableCapacity(), "the protocol default of QPACK_MAX_TABLE_CAPACITY is 0");
        assertEquals(Long.MAX_VALUE, settings.maxFieldSectionSize(), "MAX_FIELD_SECTION_SIZE defaults to unlimited");
        assertEquals(0L, settings.qpackBlockedStreams(), "the protocol default of QPACK_BLOCKED_STREAMS is 0");
        assertFalse(settings.enableConnectProtocol(), "extended CONNECT is off by default");
    }

    @Test
    public void testLocalDefaults() {
        Http3Settings server = Http3Settings.defaultLocalSettings(true);
        assertEquals(Http3Settings.DEFAULT_LOCAL_QPACK_MAX_TABLE_CAPACITY, server.qpackMaxTableCapacity());
        assertEquals(Http3Settings.DEFAULT_LOCAL_MAX_FIELD_SECTION_SIZE, server.maxFieldSectionSize());
        assertEquals(Http3Settings.DEFAULT_LOCAL_QPACK_BLOCKED_STREAMS, server.qpackBlockedStreams());
        assertTrue(server.enableConnectProtocol(), "the server offers extended CONNECT");

        Http3Settings client = Http3Settings.defaultLocalSettings(false);
        assertFalse(client.enableConnectProtocol(), "the client does not offer extended CONNECT");
    }

    @Test
    public void testApplyAndReadBack() {
        Http3Settings settings = new Http3Settings();
        settings.applySetting(Http3Settings.SETTINGS_QPACK_MAX_TABLE_CAPACITY, 8192);
        settings.applySetting(Http3Settings.SETTINGS_MAX_FIELD_SECTION_SIZE, 32768);
        settings.applySetting(Http3Settings.SETTINGS_QPACK_BLOCKED_STREAMS, 100);
        settings.applySetting(Http3Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL, 1);

        assertEquals(8192L, settings.qpackMaxTableCapacity());
        assertEquals(32768L, settings.maxFieldSectionSize());
        assertEquals(100L, settings.qpackBlockedStreams());
        assertTrue(settings.enableConnectProtocol());

        // Unknown identifiers are ignored, see RFC 9114 Section 7.2.4.
        settings.applySetting(0x63, 7);
        assertEquals(0L, settings.setting(0x63));
    }

    @Test
    public void testCopyConstructor() {
        Http3Settings original = new Http3Settings();
        original.qpackMaxTableCapacity(4096);
        original.maxFieldSectionSize(16384);
        original.qpackBlockedStreams(50);
        original.enableConnectProtocol(true);

        Http3Settings copy = new Http3Settings(original);
        assertEquals(4096L, copy.qpackMaxTableCapacity());
        assertEquals(16384L, copy.maxFieldSectionSize());
        assertEquals(50L, copy.qpackBlockedStreams());
        assertTrue(copy.enableConnectProtocol());

        // The copy is independent.
        copy.qpackMaxTableCapacity(1024);
        assertEquals(4096L, original.qpackMaxTableCapacity());
    }

    @Test
    public void testInvalidValuesAreRejected() {
        Http3Settings settings = new Http3Settings();
        assertThrows(IllegalArgumentException.class, () -> settings.qpackMaxTableCapacity(-1));
        assertThrows(IllegalArgumentException.class, () -> settings.maxFieldSectionSize(-1));
        assertThrows(IllegalArgumentException.class, () -> settings.qpackBlockedStreams(-1));
    }

    @Test
    public void testReservedSettingIdentifiers() {
        // 0x1f * N + 0x21 is reserved for greasing, see RFC 9114 Section 11.2.2.1.
        assertTrue(Http3Settings.isReservedSetting(0x21));
        assertTrue(Http3Settings.isReservedSetting(0x40));
        assertTrue(Http3Settings.isReservedSetting(0x5f));
        assertFalse(Http3Settings.isReservedSetting(0x01));
        assertFalse(Http3Settings.isReservedSetting(0x06));
        assertFalse(Http3Settings.isReservedSetting(0x07));
        assertFalse(Http3Settings.isReservedSetting(0x08));
    }

    @Test
    public void testHttp2ReservedSettings() {
        // These were valid in HTTP/2 and must not be sent in HTTP/3.
        assertTrue(Http3Settings.isHttp2Reserved(0x00));
        assertTrue(Http3Settings.isHttp2Reserved(0x02));
        assertTrue(Http3Settings.isHttp2Reserved(0x03));
        assertTrue(Http3Settings.isHttp2Reserved(0x04));
        assertTrue(Http3Settings.isHttp2Reserved(0x05));
        assertFalse(Http3Settings.isHttp2Reserved(0x01));
        assertFalse(Http3Settings.isHttp2Reserved(0x06));
        assertFalse(Http3Settings.isHttp2Reserved(0x21));
    }

    @Test
    public void testSettingsPayloadContainsGrease() {
        Http3Settings settings = Http3Settings.defaultLocalSettings(true);
        byte[] payload = settings.settingsPayload();

        int position = 0;
        boolean grease = false;
        boolean capacity = false;
        boolean blocked = false;
        boolean connect = false;
        boolean fieldSize = false;
        while (position < payload.length) {
            long[] id = QuicVarInt.decode(payload, position);
            position += id[1];
            long[] value = QuicVarInt.decode(payload, position);
            position += value[1];
            if (id[0] == Http3Settings.SETTINGS_GREASE) {
                grease = true;
                assertEquals(1L, value[0]);
            } else if (id[0] == Http3Settings.SETTINGS_QPACK_MAX_TABLE_CAPACITY) {
                capacity = true;
            } else if (id[0] == Http3Settings.SETTINGS_QPACK_BLOCKED_STREAMS) {
                blocked = true;
            } else if (id[0] == Http3Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL) {
                connect = true;
            } else if (id[0] == Http3Settings.SETTINGS_MAX_FIELD_SECTION_SIZE) {
                fieldSize = true;
            }
        }
        assertEquals(payload.length, position, "the payload is a sequence of id/value pairs");
        assertTrue(grease, "RFC 9114 Section 7.2.4.1: at least one reserved setting is included");
        assertTrue(capacity);
        assertTrue(blocked);
        assertTrue(connect, "the server advertises extended CONNECT");
        assertTrue(fieldSize);
    }

    @Test
    public void testAdvertisedValuesOmitDefaults() {
        Http3Settings settings = new Http3Settings();
        settings.maxFieldSectionSize(Long.MAX_VALUE);
        settings.enableConnectProtocol(false);
        Map<Long, Long> advertised = settings.advertisedValues();
        assertFalse(advertised.containsKey(Http3Settings.SETTINGS_MAX_FIELD_SECTION_SIZE), "the unlimited default is not advertised");
        assertFalse(advertised.containsKey(Http3Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL));
        assertTrue(advertised.containsKey(Http3Settings.SETTINGS_QPACK_MAX_TABLE_CAPACITY));
        assertTrue(advertised.containsKey(Http3Settings.SETTINGS_QPACK_BLOCKED_STREAMS));
    }

    @Test
    public void testSettingLookup() {
        Http3Settings settings = new Http3Settings();
        settings.qpackMaxTableCapacity(1024);
        settings.qpackBlockedStreams(1);
        settings.enableConnectProtocol(true);
        assertEquals(1024L, settings.setting(Http3Settings.SETTINGS_QPACK_MAX_TABLE_CAPACITY));
        assertEquals(1L, settings.setting(Http3Settings.SETTINGS_QPACK_BLOCKED_STREAMS));
        assertEquals(1L, settings.setting(Http3Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL));
        assertEquals(Long.MAX_VALUE, settings.setting(Http3Settings.SETTINGS_MAX_FIELD_SECTION_SIZE));
        assertEquals(0L, settings.setting(0x99), "an unknown identifier reads as 0");
    }
}
