/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicRetryTokensTest {
    private final AtomicLong        now      = new AtomicLong(100);
    private final QuicRetryTokens   tokens   = new QuicRetryTokens(now::get);
    private final InetSocketAddress address  = new InetSocketAddress("127.0.0.1", 1200);
    private final byte[]            original = { 1, 2, 3, 4, 5, 6, 7, 8 };
    private final byte[]            retry    = { 8, 7, 6, 5, 4, 3, 2, 1 };
    private final byte[]            client   = { 11, 12, 13, 14, 15, 16, 17, 18 };

    @Test
    void addressTokenAllowsNewPortButRequiresVersionIpAndListener() throws Exception {
        byte[] token = tokens.issueAddressToken(address, QuicVersion.VERSION_1);
        assertTrue(QuicRetryTokens.isAddressToken(token));
        assertFalse(tokens.validate(token, address, QuicVersion.VERSION_1, retry, client).recognized);
        assertFalse(tokens.validatesAddressToken(issue(), address, QuicVersion.VERSION_1));
        assertTrue(tokens.validatesAddressToken(token, new InetSocketAddress("127.0.0.1", 1201), QuicVersion.VERSION_1));
        assertFalse(tokens.validatesAddressToken(token, new InetSocketAddress("127.0.0.2", 1200), QuicVersion.VERSION_1));
        assertFalse(tokens.validatesAddressToken(token, address, QuicVersion.VERSION_2));
        assertFalse(new QuicRetryTokens(now::get).validatesAddressToken(token, address, QuicVersion.VERSION_1));
        assertFalse(Arrays.equals(token, tokens.issueAddressToken(address, QuicVersion.VERSION_1)));
    }

    @Test
    void addressTokenRejectsExpiredAndInvalidCiphertext() throws Exception {
        byte[] token = tokens.issueAddressToken(address, QuicVersion.VERSION_1);
        now.addAndGet(TimeUnit.MINUTES.toNanos(10) - 1);
        assertTrue(tokens.validatesAddressToken(token, address, QuicVersion.VERSION_1));
        byte[] invalid = token.clone();
        invalid[invalid.length - 1] ^= 1;
        assertFalse(tokens.validatesAddressToken(invalid, address, QuicVersion.VERSION_1));
        now.incrementAndGet();
        assertFalse(tokens.validatesAddressToken(token, address, QuicVersion.VERSION_1));
    }

    @Test
    public void ipv4AndIpv6RoundTrip() throws Exception {
        for (InetSocketAddress addr : new InetSocketAddress[] { address, new InetSocketAddress("::1", 1200) }) {
            byte[] token = tokens.issue(addr, 1, original, retry, client);
            QuicRetryTokens.Validation result = tokens.validate(token, addr, 1, retry, client);
            assertTrue(result.recognized);
            assertArrayEquals(original, result.originalCid);
        }
    }

    @Test
    public void everyByteIsAuthenticated() throws Exception {
        byte[] token = issue();
        for (int i = 0; i < token.length; i++) {
            byte[] corrupt = token.clone();
            corrupt[i] ^= 1;

            assertNull(validate(corrupt), "mutation at " + i);
            assertFalse(tokens.validate(corrupt, address, 1, retry, client).recognized, "unauthenticated issuer at " + i);
        }
        assertArrayEquals(original, validate(token));
    }

    @Test
    public void truncatedAndExtendedTokensAreRejected() throws Exception {
        byte[] token = issue();
        for (int i = 0; i < token.length; i++)
            assertNull(validate(Arrays.copyOf(token, i)));

        assertNull(validate(Arrays.copyOf(token, token.length + 1)));
        assertNull(validate(new byte[65536]));
    }

    @Test
    public void listenerKeysAreIsolated() throws Exception {
        QuicRetryTokens.Validation result = new QuicRetryTokens(now::get).validate(issue(), address, 1, retry, client);
        assertFalse(result.recognized);
        assertNull(result.originalCid);
    }

    @Test
    public void sameAddressHashDoesNotAuthorizeAnotherAddress() throws Exception {
        InetSocketAddress collision = new InetSocketAddress("127.0.0.2", 1199);
        assertEquals(address.hashCode(), collision.hashCode());
        QuicRetryTokens.Validation result = tokens.validate(issue(), collision, 1, retry, client);
        assertTrue(result.recognized);
        assertNull(result.originalCid);
    }

    @Test
    public void tokenIsBoundToPortVersionAndBothCurrentCids() throws Exception {
        byte[] token = issue();
        assertNull(tokens.validate(token, new InetSocketAddress("127.0.0.1", 1201), 1, retry, client).originalCid);
        assertNull(tokens.validate(token, address, QuicVersion.VERSION_2, retry, client).originalCid);
        assertNull(tokens.validate(token, address, 1, original, client).originalCid);
        assertNull(tokens.validate(token, address, 1, retry, original).originalCid);
    }

    @Test
    public void lifetimeUsesMonotonicElapsedTime() throws Exception {
        byte[] token = issue();
        now.addAndGet(TimeUnit.SECONDS.toNanos(60));
        assertArrayEquals(original, validate(token));
        now.incrementAndGet();

        assertNull(validate(token));
        assertTrue(tokens.validate(token, address, 1, retry, client).recognized);
    }

    @Test
    public void futureTimestampIsRejectedAndNanoTimeWrapIsSafe() throws Exception {
        byte[] token = issue();
        now.decrementAndGet();
        assertNull(validate(token));
        now.set(Long.MAX_VALUE - 5);
        token = issue();
        now.addAndGet(10);
        assertArrayEquals(original, validate(token));
    }

    @Test
    public void repeatedIssuanceUsesDistinctNonces() throws Exception {
        byte[] first = issue();
        byte[] second = issue();
        assertFalse(Arrays.equals(first, second));
        assertArrayEquals(original, validate(first));
        assertArrayEquals(original, validate(second));
    }

    @Test
    public void cidBoundsIncludeZeroAndTwentyBytes() throws Exception {
        for (int length : new int[] { 0, 20 }) {
            byte[] cid = new byte[length];
            byte[] token = tokens.issue(address, 1, cid, cid, cid);
            assertArrayEquals(cid, tokens.validate(token, address, 1, cid, cid).originalCid);
        }
        assertThrows(IllegalArgumentException.class, () -> tokens.issue(address, 1, new byte[21], retry, client));
    }

    private byte[] issue() throws Exception {
        return tokens.issue(address, 1, original, retry, client);
    }

    private byte[] validate(byte[] token) throws Exception {
        return tokens.validate(token, address, 1, retry, client).originalCid;
    }
}
