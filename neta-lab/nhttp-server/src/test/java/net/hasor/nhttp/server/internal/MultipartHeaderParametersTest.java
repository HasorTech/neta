/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.headers.HttpContentDisposition;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartHeaderParametersTest {
    @Test
    public void mimeCommentsAreIgnoredBetweenLexicalTokens() {
        for (String type : new String[] { "(leading) text (type) / (subtype) plain (end); (name) charset (equals) = (value) ISO-8859-1 (tail)", "text/plain; charset=(note)\"ISO-8859-1\"", "text/plain; charset=ISO-8859-1 (note)" }) {
            assertEquals("ISO-8859-1", MultipartHeaderParameters.charset(type), type);
        }
    }

    @Test
    public void nestedCommentsAndEscapedParenthesesDoNotSupplyParameters() {
        assertEquals("UTF-8", MultipartHeaderParameters.charset("text/plain (outer (charset=ISO-8859-1) escaped\\)still); charset=UTF-8"));
    }

    @Test
    public void quotedParenthesesRemainLiteral() {
        assertEquals("(UTF-8)", MultipartHeaderParameters.charset("text/plain; charset=\"(UTF-8)\""));
        assertEquals("UTF-8", MultipartHeaderParameters.charset("text/plain; note=\"(charset=bad);\\\"\"; charset=UTF-8"));
    }

    @Test
    public void commentsDoNotJoinSeparateTokens() {
        for (String type : new String[] { "te(note)xt/plain", "text/pl(note)ain", "text/plain; char(note)set=UTF-8", "text/plain; charset=UTF(note)-8", "text/plain; charset=\"UTF\"(note)\"-8\"" }) {
            assertThrows(HttpBadRequestException.class, () -> MultipartHeaderParameters.charset(type), type);
        }
    }

    @Test
    public void malformedCommentsAreRejected() {
        for (String suffix : new String[] { " (unclosed", " (escaped\\", " (outer(inner)", " )", " (line\rbreak)", " (line\nbreak)", " (nul\0)", " (del\u007f)", " (escaped\\\n)" }) {
            assertThrows(HttpBadRequestException.class, () -> MultipartHeaderParameters.charset("text/plain; charset=UTF-8" + suffix), suffix);
        }
    }

    @Test
    public void commentsCannotHideDuplicateCharsets() {
        assertThrows(HttpBadRequestException.class, () -> MultipartHeaderParameters.charset("text/plain; charset=UTF-8; (ignored) CHARSET=ISO-8859-1"));
    }

    @Test
    public void deeplyNestedCommentsDoNotUseTheCallStack() {
        String comment = "(".repeat(10000) + "note" + ")".repeat(10000);
        assertEquals("UTF-8", MultipartHeaderParameters.charset("text/plain " + comment + "; charset=UTF-8"));
    }

    @Test
    public void dispositionAndEmptyParameterPoliciesAreUnchanged() {
        assertEquals("field(note)", HttpContentDisposition.parameter("form-data; name=\"field(note)\"", "name"));
        assertNull(HttpContentDisposition.parameter("form-data (note); name=field", "name"));
        assertThrows(HttpBadRequestException.class, () -> MultipartHeaderParameters.charset("text/plain;; charset=UTF-8;"));
        assertNull(MultipartHeaderParameters.charset(null));
    }
}
