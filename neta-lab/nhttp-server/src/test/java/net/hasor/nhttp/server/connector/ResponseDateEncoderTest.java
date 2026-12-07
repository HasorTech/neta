/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.TimeZone;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ResponseDateEncoderTest {
    private static final String DATE = "Sun, 06 Nov 1994 08:49:37 GMT";

    @Test
    public void nonHttpOutputPassesThroughWithoutChangingOwnership() throws Throwable {
        ProtoQueue<Object> src = new ProtoQueue<>(1);
        ProtoQueue<Object> dst = new ProtoQueue<>(1);
        ByteBuf bytes = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        src.offerMessage(bytes);
        try {
            ResponseDateEncoder encoder = new ResponseDateEncoder();
            assertEquals(ProtoStatus.Next, encoder.onMessage(null, src, dst));
            assertFalse(src.hasMore());
            assertSame(bytes, dst.peekMessage());
            assertEquals(1, bytes.refCnt());
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
        assertEquals(0, bytes.refCnt());
    }

    @Test
    public void fullMessageRetainsItsBodyAndIndependentTrailers() {
        ByteBuf body = ByteBuf.wrap(new byte[] { 1, 2 });
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
        response.trailingHeaders().addHeader("X-Trailer", "end");
        try {
            assertSame(response, pass(new ResponseDateEncoder(), response));
            assertDate(response);
            assertFalse(response.trailingHeaders().containsHeader(HttpHeaderNames.DATE));
            assertEquals("end", response.trailingHeaders().getString("X-Trailer"));
            assertSame(body, response.content());
            assertEquals(1, body.refCnt());
        } finally {
            response.release();
        }
        assertEquals(0, body.refCnt());
    }

    @Test
    public void splitExplicitDateIsNotDuplicatedAndDoesNotLeakToNextResponse() {
        ResponseDateEncoder encoder = new ResponseDateEncoder();
        pass(encoder, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK)).release();
        DefaultHttpHeaders first = new DefaultHttpHeaders().addHeader("dAtE", "Sat Dec 31 23:59:60 2016");
        try {
            assertSame(first, pass(encoder, first));
            assertEquals(List.of("Sat, 31 Dec 2016 23:59:60 GMT"), first.getValues(HttpHeaderNames.DATE));
        } finally {
            first.release();
        }

        DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
        try {
            pass(encoder, last);
            assertFalse(last.containsHeader(HttpHeaderNames.DATE));
        } finally {
            last.release();
        }
        pass(encoder, new DefaultLastHttpContent(ByteBuf.EMPTY)).release();

        DefaultFullHttpResponse next = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        try {
            pass(encoder, next);
            assertDate(next);
            assertNotEquals(DATE, next.getString(HttpHeaderNames.DATE));
        } finally {
            next.release();
        }
    }

    @Test
    public void duplicateDatesRemainVisibleToTheProtocolEncoder() {
        ResponseDateEncoder encoder = new ResponseDateEncoder();
        DefaultFullHttpResponse full = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        full.addHeader("Date", "invalid").addHeader("dAtE", DATE);
        try {
            assertSame(full, pass(encoder, full));
            assertEquals(List.of("invalid", DATE), full.getValues(HttpHeaderNames.DATE));
        } finally {
            full.release();
        }

        pass(encoder, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK)).release();
        DefaultHttpHeaders first = new DefaultHttpHeaders().addHeader("Date", DATE);
        DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
        last.addHeader("dAtE", "invalid");
        try {
            assertSame(first, pass(encoder, first));
            assertSame(last, pass(encoder, last));
            assertEquals(List.of(DATE), first.getValues(HttpHeaderNames.DATE));
            assertEquals(List.of("invalid"), last.getValues(HttpHeaderNames.DATE));
        } finally {
            first.release();
            last.release();
        }
    }

    @Test
    public void http3DateHandlingRetainsItsPreviousPolicy() {
        ResponseDateEncoder encoder = new ResponseDateEncoder();
        DefaultFullHttpResponse generated = new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK);
        DefaultFullHttpResponse explicit = new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK);
        String legacy = "Sun Nov  6 08:49:37 1994";
        explicit.addHeader(HttpHeaderNames.DATE, legacy);
        try {
            assertSame(generated, pass(encoder, generated));
            assertDate(generated);
            assertSame(explicit, pass(encoder, explicit));
            assertEquals(List.of(legacy), explicit.getValues(HttpHeaderNames.DATE));
        } finally {
            generated.release();
            explicit.release();
        }
    }

    @Test
    public void fullOutputDoesNotConsumeOrMutateTheWaitingMessage() {
        ResponseDateEncoder encoder = new ResponseDateEncoder();
        ProtoQueue<Object> src = new ProtoQueue<>(1);
        ProtoQueue<Object> dst = new ProtoQueue<>(1);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
        src.offerMessage(response);
        dst.offerMessage(new DefaultLastHttpContent(ByteBuf.EMPTY));
        try {
            assertEquals(ProtoStatus.Next, encoder.onMessage(null, src, dst));
            assertSame(response, src.peekMessage());
            assertFalse(response.containsHeader(HttpHeaderNames.DATE));

            ((HttpObject) dst.takeMessage()).release();
            encoder.onMessage(null, src, dst);

            assertFalse(src.hasMore());
            assertSame(response, dst.peekMessage());
            assertDate(response);
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }

    @Test
    public void informationalRequestsAndTrailersDoNotGainDates() {
        ResponseDateEncoder encoder = new ResponseDateEncoder();
        for (HttpHeaders headers : new HttpHeaders[] { new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE), new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"), new DefaultTrailerHttpHeaders() }) {
            try {
                pass(encoder, headers);
                assertFalse(headers.containsHeader(HttpHeaderNames.DATE));
            } finally {
                headers.release();
            }
        }

        DefaultFullHttpResponse information = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.valueOf(103));
        information.addHeader("Date", "Sunday, 06-Nov-94 08:49:37 GMT");
        try {
            pass(encoder, information);
            assertEquals(List.of(DATE), information.getValues("Date"));
        } finally {
            information.release();
        }
    }

    @Test
    public void generatedDateIsIndependentOfDefaultLocaleAndTimeZone() {
        Locale locale = Locale.getDefault();
        TimeZone zone = TimeZone.getDefault();

        try {
            Locale.setDefault(Locale.CHINA);
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
            try {
                pass(new ResponseDateEncoder(), response);
                assertDate(response);
            } finally {
                response.release();
            }
        } finally {
            Locale.setDefault(locale);
            TimeZone.setDefault(zone);
        }
    }

    private static HttpObject pass(ResponseDateEncoder encoder, HttpObject message) {
        ProtoQueue<Object> src = new ProtoQueue<>(1);
        ProtoQueue<Object> dst = new ProtoQueue<>(1);
        src.offerMessage(message);
        try {
            assertEquals(ProtoStatus.Next, encoder.onMessage(null, src, dst));
            assertFalse(src.hasMore());
            return (HttpObject) dst.takeMessage();
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }

    private static void assertDate(HttpHeaders headers) {
        List<String> dates = headers.getValues(HttpHeaderNames.DATE);
        assertEquals(1, dates.size());
        String date = dates.get(0);
        assertTrue(date.matches("[A-Z][a-z]{2}, [0-9]{2} [A-Z][a-z]{2} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT"), date);
        ZonedDateTime.parse(date, DateTimeFormatter.RFC_1123_DATE_TIME);
    }
}
