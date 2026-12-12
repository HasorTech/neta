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
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3Stream;
import net.hasor.neta.codec.http.h3.Http3StreamState;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** {@link Http3Stream} 的 stream 状态记录，见 RFC 9114 第 4.1 节。 */
public class Http3StreamStateTest extends Http3CodecTestSupport {

    @Test
    public void testStates() {
        assertEquals(4, Http3StreamState.values().length);
        assertEquals(Http3StreamState.IDLE, Http3StreamState.valueOf("IDLE"));
        assertEquals(Http3StreamState.OPEN, Http3StreamState.valueOf("OPEN"));
        assertEquals(Http3StreamState.HALF_CLOSED, Http3StreamState.valueOf("HALF_CLOSED"));
        assertEquals(Http3StreamState.CLOSED, Http3StreamState.valueOf("CLOSED"));
    }

    @Test
    public void testNewStreamStartsIdle() {
        Http3Stream stream = new Http3Stream(4);
        assertEquals(4L, stream.streamId());
        assertEquals(Http3StreamState.IDLE, stream.state());
        assertFalse(stream.headersReceived(), "no message has started");
        assertFalse(stream.trailersReceived(), "no trailers have arrived");
    }

    @Test
    public void testStateTransitions() {
        Http3Stream stream = new Http3Stream(0);
        stream.state(Http3StreamState.OPEN);
        assertEquals(Http3StreamState.OPEN, stream.state());
        stream.state(Http3StreamState.HALF_CLOSED);
        assertEquals(Http3StreamState.HALF_CLOSED, stream.state());
        stream.state(Http3StreamState.CLOSED);
        assertEquals(Http3StreamState.CLOSED, stream.state());
    }

    @Test
    public void testToStringCarriesIdAndState() {
        Http3Stream stream = new Http3Stream(8);
        stream.state(Http3StreamState.OPEN);
        String text = stream.toString();
        assertTrue(text.contains("8"), text);
        assertTrue(text.contains("OPEN"), text);
    }
}
