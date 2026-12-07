/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.http;
import net.hasor.cobble.StringUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class HttpHeaderAccessBenchmarkTest {
    @Test
    public void bothEnginesObserveTheSameRotatingHeaders() throws Throwable {
        for (int count : new int[] { 4, 12, 32, 64 }) {
            for (String access : new String[] { "decode", "lookup", "first", "repeat" }) {
                HttpHeaderAccessBenchmark benchmark = new HttpHeaderAccessBenchmark();
                benchmark.headerCount = count;
                benchmark.access = access;
                benchmark.setupTrial();
                benchmark.captureBaseline();
                try {
                    for (int rotation = 0; rotation < 2; rotation++) {
                        for (int i = 0; i < 16; i++) {
                            assertEquals(expected(count, access, i), benchmark.neta_decodeAndAccess(), count + ":" + access);
                        }
                        for (int i = 0; i < 16; i++) {
                            assertEquals(expected(count, access, i), benchmark.netty_decodeAndAccess(), count + ":" + access);
                        }
                    }
                } finally {
                    benchmark.tearDownTrial();
                    benchmark.assertNoLeak();
                }
            }
        }
    }

    private static int expected(int count, String access, int variant) {
        switch (access) {
            case "decode":
                return count;
            case "lookup":
                return count + 3;
            default:
                // The middle query resolves to Host in the four-field corpus.
                int middle = count / 2 - 1;
                String prefix = "value-" + variant + '-';
                String middleValue = middle == 1 ? "headers-" + variant + ".example" : prefix + middle;
                int sum = (prefix + 0).hashCode() + middleValue.hashCode() + (prefix + (count - 1)).hashCode();
                return count + (StringUtils.equalsIgnoreCase("repeat", access) ? 4 : 1) * sum;
        }
    }
}
