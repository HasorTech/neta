/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class JsonPathTest {
    @Test
    void wildcardDistinguishesAnArrayIndexFromANumericField() {
        JsonPath users = JsonPath.ROOT.field("users");
        JsonPath name = users.index(0).index(1).field("0").field("name");
        JsonPathMatcher matcher = JsonPathMatcher.compile("$.users[*][*]['0'].name");
        assertTrue(matcher.matches(name));
        assertFalse(matcher.matches(users.index(0).index(1).index(0).field("name")));
        assertTrue(name.matches("$.users[0][1].*.name"));
        assertFalse(name.matches("$.users[0].*.*.name"));
        assertTrue(name.get(0).isField());
        assertTrue(name.get(1).isIndex());
        assertEquals(1, name.get(2).getIndex());
        assertEquals("0", name.getParent().getName());
        assertEquals(5, name.getDepth());
        assertSame(users, name.get(0));
        assertThrows(IndexOutOfBoundsException.class, () -> name.get(5));
        assertEquals("$.users[0][1]['0'].name", name.toString());
        assertEquals("/users/0/1/0/name", name.toPointer());
    }

    @Test
    void fieldNamesAreEscapedAndRoundTripAsLiterals() {
        JsonPath path = JsonPath.ROOT.field("").field("a/b~c").field("a'b\\c").field("*").field("中文");
        assertEquals("//a~1b~0c/a'b\\c/*/中文", path.toPointer());
        assertTrue(path.matches(path.toString()));
        assertEquals("", JsonPath.ROOT.toPointer());
        assertTrue(JsonPath.ROOT.matches("$"));
        assertFalse(JsonPath.ROOT.field("anything").matches("$['*']"));
        assertNotEquals(JsonPath.ROOT.field("0"), JsonPath.ROOT.index(0));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "$..name", "name", "$[-1]", "$[]", "$[00]", "$[9999999999]", "$.0", "$['x'", "$[0]x" })
    void malformedExpressionsAreRejected(String expression) {
        assertThrows(IllegalArgumentException.class, () -> JsonPathMatcher.compile(expression));
    }
}
