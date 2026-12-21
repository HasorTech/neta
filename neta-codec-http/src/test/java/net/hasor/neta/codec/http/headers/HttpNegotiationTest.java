/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.headers;
import java.util.EnumSet;
import java.util.List;
import net.hasor.neta.codec.http.HttpBodyCoding;
import net.hasor.neta.codec.http.HttpHeaderUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static net.hasor.neta.codec.http.HttpBodyCoding.DEFLATE;
import static org.junit.jupiter.api.Assertions.*;

class HttpNegotiationTest {
    @ParameterizedTest
    @CsvSource({ "0, 0", "0., 0", "0.001, 1", "0.1, 100", "0.12, 120", "0.999, 999", "1, 1000", "1.000, 1000" })
    void qvalueUsesExactThousandths(String input, int expected) {
        assertEquals(expected, HttpNegotiation.parseQuality(input));
        assertEquals(expected, HttpNegotiation.parse("gzip; Q=" + input).quality("GZip"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", ".5", "-1", "1.001", "2", "0.0123", "0.a", "0.2;q=1", "\"0.5\"", "0.３" })
    void invalidWeightNeverEnablesAnOffer(String input) {
        assertEquals(-1, HttpNegotiation.parseQuality(input));
        String field = "gzip;q=" + input + ", deflate;q=0.001, *;q=1";
        assertFalse(HttpHeaderUtils.hasValidNegotiationWeights(field));
        assertEquals("deflate", HttpNegotiation.parse(field).select("gzip", "deflate"));
    }

    @Test
    void quotedDelimitersAndEscapedQuotesDoNotCreatePreferences() {
        String field = "text/plain;note=\"a\\\",text/event-stream;q=9\";q=0.25, application/json";
        assertTrue(HttpNegotiation.hasValidWeights(field));
        var preferences = HttpNegotiation.parse(field);
        assertEquals(-1, preferences.explicitQuality("text/event-stream"));
        assertEquals(250, preferences.quality("text/plain"));
        assertEquals("application/json", preferences.select("text/plain", "application/json"));
        assertFalse(HttpNegotiation.hasValidWeights("text/plain;note=\"unfinished"));
    }

    @Test
    void moreSpecificMediaRangeOverridesWildcardIncludingRejection() {
        var preferences = HttpNegotiation.parse("*/*, text/*;q=0.6, text/event-stream;q=0");
        assertEquals(0, preferences.quality("text/event-stream"));
        assertEquals(600, preferences.quality("text/plain"));
        assertEquals(1000, preferences.quality("application/json"));
        assertNull(preferences.select("text/event-stream"));
    }

    @Test
    void repeatedFieldsKeepBestWeightAndServerOrderBreaksTies() {
        var preferences = HttpNegotiation.parse(List.of("json;q=0", "xml;q=0.6, JSON;q=0.6", "json;q=0.2"));
        assertEquals("json", preferences.select("json", "xml"));
        assertEquals("xml", preferences.select("xml", "json"));
        assertTrue(preferences.prefersExplicit("json"));
    }

    @Test
    void onlySupportedRepresentationsParticipateInSelection() {
        var preferences = HttpNegotiation.parse("image/png, application/json;q=0.2, text/plain;q=0.4");
        assertEquals("text/plain", preferences.select("application/json", "text/plain"));
        assertNull(preferences.select("image/jpeg"));
    }

    @ParameterizedTest
    @CsvSource({ "'gzip;q=0.5, deflate;q=0.8', DEFLATE", "'deflate, gzip', GZIP", "'gzip;q=0, *;q=1', DEFLATE", "'identity;q=0.9, gzip;q=0.8',", "'gzip;q=0.7, identity;q=0.7', GZIP", "'deflate;q=0, gzip;q=0.4, *;q=1', GZIP", "'gzip;q=0, deflate;q=0',", "'br, x-gzip;Q=0.125', GZIP", "''," })
    void negotiatesResponseEncoding(String field, HttpBodyCoding expected) {
        assertEquals(expected, HttpNegotiation.selectEncoding(List.of(field), EnumSet.allOf(HttpBodyCoding.class)));
    }

    @Test
    void disabledCodingDoesNotOutrankAnEnabledAlternative() {
        var fields = List.of("gzip, deflate;q=0.1", "DEFLATE;q=0.7, identity;q=0.5");
        assertEquals(DEFLATE, HttpNegotiation.selectEncoding(fields, EnumSet.of(DEFLATE)));
    }
}
