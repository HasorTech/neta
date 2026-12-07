/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HeaderSensitivityTest {
    @Test
    public void appendFromACustomViewHandlesAliasingAndSensitivity() {
        DefaultHttpHeaders backing = new DefaultHttpHeaders();
        DefaultHttpHeaders copy = new DefaultHttpHeaders();

        try {
            backing.addHeader("x-a", "one", true).addHeader("x-b", "two");
            HttpHeaders view = new HeaderView(backing);
            copy.appendHeaders(view);
            assertEquals(List.of("x-a:one:true", "x-b:two:false"), rows(copy));
            backing.appendHeaders(view);
            assertEquals(List.of("x-a:one:true", "x-b:two:false", "x-a:one:true", "x-b:two:false"), rows(backing));
        } finally {
            backing.release();
            copy.release();
        }
    }

    @Test
    public void visitsInterleavedDuplicatesWithIndependentSensitivity() {
        DefaultHttpHeaders fields = new DefaultHttpHeaders();
        try {
            fields.addHeader("x-a", "one", true).addHeader("x-b", "two").addHeader("x-a", "one", false);
            assertEquals(List.of("x-a:one:true", "x-b:two:false", "x-a:one:false"), rows(fields));
        } finally {
            fields.release();
        }
    }

    @Test
    public void copySelfAppendAndOwnershipTransferPreserveSensitivity() {
        DefaultHttpHeaders source = new DefaultHttpHeaders();
        DefaultHttpHeaders copy = new DefaultHttpHeaders();
        DefaultHttpHeaders moved = new DefaultHttpHeaders();

        try {
            source.addHeader("x-a", "one", true).addHeader("x-a", "two", false);
            copy.appendHeaders(source);
            source.release();
            copy.appendHeaders(copy);
            moved.appendOrTransferHeaders(copy);
            assertEquals(0, copy.headerSize());

            copy.release();
            assertEquals(List.of("x-a:one:true", "x-a:two:false", "x-a:one:true", "x-a:two:false"), rows(moved));
        } finally {
            source.release();
            copy.release();
            moved.release();
        }
    }

    @Test
    public void fullMessagesAndCopiesExposeOnlyTheirInitialFields() {
        DefaultHttpHeaders source = new DefaultHttpHeaders().addHeader("x-a", "one", true);
        FullHttpRequest request = new DefaultFullHttpRequest(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/"), new HttpHeaders[] { source }, ByteBuf.EMPTY);
        FullHttpResponse response = new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK), ByteBuf.EMPTY, source);
        DefaultHttpHeaders copy = new DefaultHttpHeaders();
        source.release();
        try {
            request.trailingHeaders().addHeader("x-trailer", "private", true);
            response.addHeader("x-b", "two", false);
            response.trailingHeaders().appendHeaders(request.trailingHeaders());
            copy.appendHeaders(request).appendHeaders(response);

            assertEquals(List.of("x-a:one:true"), rows(request));
            assertEquals(List.of("x-a:one:true", "x-b:two:false"), rows(response));
            assertEquals(List.of("x-trailer:private:true"), rows(response.trailingHeaders()));
            assertEquals(List.of("x-a:one:true", "x-a:one:true", "x-b:two:false"), rows(copy));
        } finally {
            request.release();
            response.release();
            copy.release();
        }
    }

    @Test
    public void replacementPreservesAnySensitiveValueRegardlessOfCaseOrPosition() {
        for (boolean first : new boolean[] { true, false }) {
            DefaultHttpHeaders fields = new DefaultHttpHeaders();
            try {
                fields.addHeader("X-A", "one", first).addHeader("x-a", "two", !first);
                fields.setHeader("x-A", "joined");
                assertEquals(List.of("x-A:joined:true"), rows(fields));
                fields.removeHeader("X-A").addHeader("x-a", "new");
                assertEquals(List.of("x-a:new:false"), rows(fields));
            } finally {
                fields.release();
            }
        }
    }

    @Test
    public void entryPoolReuseAndClearDoNotLeakSensitivity() {
        DefaultHttpHeaders fields = new DefaultHttpHeaders();
        try {
            for (int i = 0; i < 100; i++) {
                fields.addHeader("x-a", "secret", true);
                assertEquals(List.of("x-a:secret:true"), rows(fields));
                fields.clearHeader().addHeader("x-a", "public");
                assertEquals(List.of("x-a:public:false"), rows(fields));

                fields.release();
            }
        } finally {
            fields.release();
        }
    }

    @Test
    public void compactBorrowedFieldsAndOwnedFieldsShareTheVisitorContract() {
        ByteBuf bytes = ByteBuf.wrap("Name:42".getBytes(StandardCharsets.US_ASCII));
        DefaultHttpHeaders fields = new DefaultHttpHeaders();
        DefaultHttpHeaders copy = new DefaultHttpHeaders();

        try {
            fields.addDecodedHeader(bytes, 0, 4, 5, 2);
            fields.addHeader("private", "secret", true);
            assertEquals(List.of("Name:42:false", "private:secret:true"), rows(fields));
            copy.appendHeaders(fields);
            fields.release();
            assertEquals(List.of("Name:42:false", "private:secret:true"), rows(copy));
        } finally {
            fields.release();
            copy.release();
            bytes.release();
        }
    }

    @Test
    public void visitorFailureDoesNotReleaseOrModifyFields() {
        DefaultHttpHeaders fields = new DefaultHttpHeaders().addHeader("private", "secret", true);
        RuntimeException failure = new RuntimeException("consumer failure");

        try {
            assertSame(failure, assertThrows(RuntimeException.class, () -> fields.forEachHeader((name, value, sensitive) -> {
                throw failure;
            })));
            assertEquals(List.of("private:secret:true"), rows(fields));
            assertThrows(NullPointerException.class, () -> fields.forEachHeader(null));
        } finally {
            fields.release();
        }
    }

    private static List<String> rows(HttpHeaders fields) {
        List<String> result = new ArrayList<>();
        fields.forEachHeader((name, value, sensitive) -> result.add(name + ":" + value + ":" + sensitive));
        return result;
    }

    private static final class HeaderView extends AbstractHttpObject<HttpHeaders> implements HttpHeaders {
        private final HttpHeaders backing;

        private HeaderView(HttpHeaders backing) {
            this.backing = backing;
        }

        @Override
        protected HttpHeaders self() {
            return this;
        }

        @Override
        public List<String> getValues(String name) {
            return this.backing.getValues(name);
        }

        @Override
        public int getInt(String name, int defaultValue) {
            return this.backing.getInt(name, defaultValue);
        }

        @Override
        public long getLong(String name, long defaultValue) {
            return this.backing.getLong(name, defaultValue);
        }

        @Override
        public String getString(String name) {
            return this.backing.getString(name);
        }

        @Override
        public boolean containsHeader(String name) {
            return this.backing.containsHeader(name);
        }

        @Override
        public Set<String> headerNames() {
            return this.backing.headerNames();
        }

        @Override
        public int headerSize() {
            return this.backing.headerSize();
        }

        @Override
        public void forEachHeader(HeaderConsumer consumer) {
            int[] visits = { 0 };
            this.backing.forEachHeader((name, value, sensitive) -> {
                assertTrue(++visits[0] <= 2, "copy must not append into the collection being traversed");
                consumer.accept(name, value, sensitive);
            });
        }

        @Override
        public HttpHeaders addHeader(String name, String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HttpHeaders addHeader(String name, String value, boolean sensitive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HttpHeaders setHeader(String name, String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HttpHeaders clearHeader() {
            throw new UnsupportedOperationException();
        }

        @Override
        public HttpHeaders removeHeader(String name) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HttpHeaders appendHeaders(HttpHeaders headers) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void release() {
            // The backing headers remain owned by the caller.
        }
    }
}
