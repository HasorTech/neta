package net.hasor.nhttp.server.internal;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.ResponseSink;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ResponseBufferLimitTest {
    @Test
    public void defaultResponseConstructorEnforcesTheDefaultLimit() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null);
        response.write(new byte[1024 * 1024]);

        assertThrows(IOException.class, () -> response.getOutputStream().write(1));
        assertFalse(response.isCommitted());
        response.release();
        assertEquals(0, sink.headersSent);
    }

    @Test
    public void limitsArePositiveAndDefaultIsBounded() {
        assertEquals(1024 * 1024, ServerConfig.builder().build().getResponseBufferLimit());
        assertEquals(257, ServerConfig.builder().responseBufferLimit(257).build().getResponseBufferLimit());
        for (int limit : new int[] { 0, -1, Integer.MIN_VALUE }) {
            assertThrows(IllegalArgumentException.class, () -> ServerConfig.builder().responseBufferLimit(limit));
            assertThrows(IllegalArgumentException.class, () -> new NetaHttpServer().responseBufferLimit(limit));
            assertThrows(IllegalArgumentException.class, () -> new InternalServletResponse(new Sink(), null, limit));
        }
    }

    @Test
    public void everyWriteOverloadRejectsAtomicallyWithoutCommitting() throws Exception {
        for (int mode = 0; mode < 7; mode++) {
            Sink sink = new Sink();
            InternalServletResponse response = new InternalServletResponse(sink, null, 257);
            byte[] prefix = new byte[256];
            Arrays.fill(prefix, (byte) 'a');
            response.write(prefix);

            int selected = mode;
            assertThrows(IOException.class, () -> write(response, selected, "xy"));
            assertFalse(response.isCommitted());
            assertFalse(response.isStreaming());
            assertEquals(0, sink.headersSent);

            response.setHeader("x-late", "mutable");
            response.getOutputStream().write('z');
            assertThrows(IOException.class, () -> response.getOutputStream().write('!'));
            response.write(new byte[0]);
            response.commit();

            assertEquals("a".repeat(256) + "z", sink.body.toString(StandardCharsets.UTF_8));
            assertEquals("257", sink.headers.getString("content-length"));
            assertEquals("mutable", sink.headers.getString("x-late"));
        }
    }

    private static void write(InternalServletResponse response, int mode, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        switch (mode) {
            case 0:
                response.write(text);
                break;
            case 1:
                response.write(bytes);
                break;
            case 2:
                response.write(bytes, 0, bytes.length);
                break;
            case 3:
                response.getOutputStream().write(bytes);
                break;
            case 4:
                response.getOutputStream().write(bytes, 0, bytes.length);
                break;
            case 5:
                response.write(new byte[4096], 1, 2);
                break;
            default:
                response.getOutputStream().write(new byte[4096], 1, 2);
        }
    }

    @Test
    public void unicodeIsChargedByEncodedBytesAndMalformedInputKeepsJdkReplacement() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 8);
        response.write("\u20ac");
        assertThrows(IOException.class, () -> response.write("\u20ac\u20ac"));
        response.write("\ud83d\ude00");
        response.write("\ud800");
        assertThrows(IOException.class, () -> response.write("x"));
        response.commit();
        assertArrayEquals("\u20ac\ud83d\ude00?".getBytes(StandardCharsets.UTF_8), sink.body.toByteArray());
    }

    @Test
    public void invalidRangesDoNotConsumeCapacity() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 2);
        assertThrows(IndexOutOfBoundsException.class, () -> response.write(new byte[3], 1, Integer.MAX_VALUE));
        assertThrows(IndexOutOfBoundsException.class, () -> response.write(new byte[3], -1, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> response.write(new byte[3], 0, -1));
        assertThrows(NullPointerException.class, () -> response.getOutputStream().write(null, 0, 1));

        response.write("ok");
        response.commit();
        assertEquals("ok", sink.body.toString(StandardCharsets.UTF_8));
    }

    @Test
    public void contentTypeUsesTheHeaderAcrossResetAndCommit() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null);
        response.setContentType("text/plain");
        assertEquals("text/plain", response.getContentType());
        response.reset();
        assertNull(response.getContentType());
        assertNull(response.getHeader("Content-Type"));

        response.addHeader("cOnTeNt-TyPe", "application/json");
        response.write("{}");
        response.flushBuffer();
        assertTrue(response.isCommitted());
        response.commit();
        assertEquals("application/json", sink.headers.getString("content-type"));
        assertEquals("application/json", response.getContentType());
        assertThrows(IllegalStateException.class, () -> response.setContentType("text/plain"));
        assertEquals("{}", sink.body.toString(StandardCharsets.UTF_8));
    }

    @Test
    public void resetRestoresBudget() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 2);
        response.write("ab");
        assertThrows(IOException.class, () -> response.write("c"));
        response.reset();
        response.write("cd");
        response.commit();
        assertEquals("cd", sink.body.toString(StandardCharsets.UTF_8));
    }

    @Test
    public void explicitFlushRestoresLocalBudgetWithoutLimitingTotalBodySize() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 2);

        for (int i = 0; i < 8; i++) {
            response.write("ab");
            if (i == 0) {
                assertThrows(IOException.class, () -> response.write("x"));
            }
            response.flushBuffer();
        }
        response.commit();

        assertEquals(1, sink.headersSent);
        assertEquals("ab".repeat(8), sink.body.toString(StandardCharsets.UTF_8));
        assertThrows(IOException.class, () -> response.getOutputStream().write(0));
    }

    @Test
    public void oversizedErrorPreservesUncommittedResponse() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 64);
        response.setStatus(201);
        response.setContentLength(2);
        response.write("ok");

        assertThrows(IOException.class, () -> response.sendError(500, "&".repeat(40)));
        assertFalse(response.isCommitted());
        assertEquals(201, response.getStatus());
        assertEquals("2", response.getHeader("content-length"));
        response.commit();
        assertEquals("ok", sink.body.toString(StandardCharsets.UTF_8));
    }

    @Test
    public void smallErrorReplacesBufferedBody() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 64);
        response.write("x".repeat(64));
        response.sendError(500, "failed");

        assertEquals(500, sink.status);
        assertEquals("<html><body><h1>500 failed</h1></body></html>", sink.body.toString(StandardCharsets.UTF_8));
    }

    @Test
    public void releaseRejectsAllFurtherBodyWrites() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 1);
        response.write("x");
        response.release();
        for (int mode = 0; mode < 7; mode++) {
            int selected = mode;
            assertThrows(IOException.class, () -> write(response, selected, "y"));
        }

        assertThrows(IOException.class, () -> response.getOutputStream().write(1));
        assertThrows(IOException.class, response::flushBuffer);
        response.commit();
        assertEquals(0, sink.headersSent);
    }

    private static final class Sink implements ResponseSink {
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();
        private       int                   headersSent;
        private       int                   status;
        private       HttpHeaders           headers;

        @Override
        public void sendHeaders(int status, HttpHeaders headers, boolean streaming) {
            this.headersSent++;
            this.status = status;
            this.headers = headers;
        }

        @Override
        public void sendContent(ByteBuf content, boolean last) {
            if (content != null) {
                try {
                    while (content.readableBytes() > 0)
                        this.body.write(content.readByte());
                } finally {
                    content.release();
                }
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public HttpVersion protocolVersion() {
            return HttpVersion.HTTP_1_1;
        }
    }
}
