/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart;
import java.util.Arrays;
import java.util.Collection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

@ParameterizedClass(name = "case={index}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("cases")
public class MultipartBoundaryTest {
    public static Collection<Object[]> cases() {
        return Arrays.asList(new Object[][] { { "multipart/form-data; boundary=simple", "simple" }, { "MULTIPART/FORM-DATA; BOUNDARY=CaseSensitive", "CaseSensitive" }, { "multipart/form-data; boundary=\"test:boundary\"", "test:boundary" }, { "multipart/form-data; boundary=\"test\\-boundary\"", "test-boundary" }, { "multipart/form-data; note=\"x; boundary=wrong\"; boundary=right", "right" }, { "multipart/form-data; note=\"x\\\"; boundary=wrong\"; boundary=right", "right" }, { "multipart/form-data; boundary=right; note=\"x; boundary=wrong\"", "right" },
                { "multipart/form-data; ; boundary=right;\t", "right" }, { "multipart/form-data; boundary=\"a b\"", "a b" }, { "multipart/form-data; boundary=" + "a".repeat(70), "a".repeat(70) }, { null, null }, { "multipart/form-data", null }, { "multipart/form-data; note=\"x; boundary=wrong\"", null }, { "multipart/form-data; x-boundary=wrong", null }, { "multipart/form-data; boundary=\"unterminated", null }, { "multipart/form-data; boundary=\"right\"junk", null }, { "multipart/form-data; boundary=right; note=\"unterminated", null },
                { "multipart/form-data; boundary=right; boundary=other", null }, { "multipart/form-data; boundary=right; BOUNDARY=right", null }, { "multipart/form-data; boundary=\"\"", null }, { "multipart/form-data; boundary=" + "a".repeat(71), null }, { "multipart/form-data; boundary=\"bad \"", null }, { "multipart/form-data; boundary=\"bad;value\"", null }, { "multipart/form-data; boundary=\"bad\\\"value\"", null }, { "multipart/form-data; boundary=\"bad\tvalue\"", null }, { "multipart/form-data; boundary=\"bad\u00e9value\"", null }, { "multipart/form-data; boundary=\"bad\\", null },
                { "multipart/form-data; boundary=bad:value", null }, { "multipart/form-data; boundary=right; note=\"bad\rvalue\"", null } });
    }

    private final String contentType;
    private final String expected;

    public MultipartBoundaryTest(String contentType, String expected) {
        this.contentType = contentType;
        this.expected = expected;
    }

    @Test
    public void extractOnlyACompleteUnambiguousBoundary() {
        assertEquals(this.expected, MultipartDecoder.extractBoundary(this.contentType));
    }
}
