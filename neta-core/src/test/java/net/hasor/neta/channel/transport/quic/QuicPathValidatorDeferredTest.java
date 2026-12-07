/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicPathValidatorDeferredTest {
    @Test
    void closeDetachesOldFutureWithoutCompletingOrTouchingTheNextAttempt() {
        QuicPathValidator validator = new QuicPathValidator();
        BasicFuture<Long> first = new BasicFuture<>();
        byte[] oldChallenge = validator.initiateChallenge(first, 1000);
        validator.challengeSent(oldChallenge, 1200);
        IOException reason = new IOException("closed");
        Runnable notification = validator.prepareClose(reason);
        assertNotNull(notification);
        assertFalse(first.isDone());
        assertFalse(validator.hasPendingChallenge());
        assertNull(validator.prepareClose(new IOException("already closed")));

        BasicFuture<Long> second = new BasicFuture<>();
        byte[] challenge = validator.initiateChallenge(second, 1000);
        validator.challengeSent(challenge, 1200);
        notification.run();
        assertSame(reason, first.getCause());
        assertFalse(second.isDone());
        assertTrue(validator.isCurrentChallenge(challenge));
        validator.onPathResponse(Arrays.copyOfRange(challenge, 1, 9));
        assertTrue(second.isDone());
        assertNull(second.getCause());
    }

    @Test
    void migrationDetachesCancellationAndPreservesPathCredit() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        validator.recordIncoming(100);
        BasicFuture<Long> old = new BasicFuture<>();
        validator.initiateChallenge(old, 1000);
        Runnable cancellation = validator.prepareMigrationStart(null, true);
        assertNotNull(cancellation);
        assertFalse(old.isDone());
        assertTrue(validator.canSendBytes(300));

        BasicFuture<Long> current = new BasicFuture<>();
        byte[] challenge = validator.initiateChallenge(current, 1000);
        validator.challengeSent(challenge, 1200);
        cancellation.run();
        assertTrue(old.isCancelled());
        assertFalse(current.isDone());
        assertTrue(validator.isCurrentChallenge(challenge));
        validator.onPathResponse(Arrays.copyOfRange(challenge, 1, 9));
        assertTrue(current.isDone());
        assertNull(current.getCause());
    }

    @Test
    void pathResponseCommitsStateBeforeDeferredCompletion() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        BasicFuture<Long> first = new BasicFuture<>();
        byte[] challenge = validator.initiateChallenge(first, 1000);
        validator.challengeSent(challenge, 1200);
        byte[] wrong = Arrays.copyOfRange(challenge, 1, 9);
        wrong[0] ^= 1;
        assertNull(validator.preparePathResponse(wrong));
        assertFalse(first.isDone());
        assertFalse(validator.isValidated());
        QuicPathValidator.ResponseResult result = validator.preparePathResponse(Arrays.copyOfRange(challenge, 1, 9));
        assertNotNull(result);
        assertNull(result.challenge);
        assertFalse(first.isDone());
        assertTrue(validator.isValidated());
        assertFalse(validator.hasPendingChallenge());

        BasicFuture<Long> second = new BasicFuture<>();
        byte[] next = validator.initiateChallenge(second, 1000);
        validator.challengeSent(next, 1200);
        result.complete();
        assertTrue(first.isDone());
        assertNull(first.getCause());
        assertFalse(second.isDone());
        assertTrue(validator.isCurrentChallenge(next));
    }

    @Test
    void shortResponseReturnsReplacementWithoutCompletingFuture() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        BasicFuture<Long> future = new BasicFuture<>();
        byte[] initial = validator.initiateChallenge(future, 1000);
        validator.challengeSent(initial, 100);
        QuicPathValidator.ResponseResult result = validator.preparePathResponse(Arrays.copyOfRange(initial, 1, 9));
        assertNotNull(result);
        assertNotNull(result.challenge);
        assertFalse(validator.awaitingAddressValidation());
        assertFalse(validator.isValidated());
        assertFalse(future.isDone());
        result.complete();
        assertFalse(future.isDone());
        validator.challengeSent(result.challenge, 1200);
        QuicPathValidator.ResponseResult second = validator.preparePathResponse(Arrays.copyOfRange(result.challenge, 1, 9));
        assertNotNull(second);
        assertFalse(future.isDone());
        second.complete();
        assertTrue(future.isDone());
        assertNull(future.getCause());
    }

    @Test
    void responseCloseAndTimeoutClaimAtMostOneCompletion() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            for (int iteration = 0; iteration < 50; iteration++) {
                QuicPathValidator validator = new QuicPathValidator();
                BasicFuture<Long> validation = new BasicFuture<>();
                AtomicInteger completions = new AtomicInteger();
                validation.onFinal(done -> completions.incrementAndGet());
                byte[] challenge = validator.initiateChallenge(validation, 1000);
                validator.challengeSent(challenge, 1200);
                byte[] response = Arrays.copyOfRange(challenge, 1, 9);
                CyclicBarrier barrier = new CyclicBarrier(3);
                Future<?> responseTask = executor.submit(() -> {
                    barrier.await();
                    QuicPathValidator.ResponseResult result = validator.preparePathResponse(response);
                    if (result != null) {
                        result.complete();
                    }
                    return null;
                });
                Future<?> closeTask = executor.submit(() -> {
                    barrier.await();
                    Runnable close = validator.prepareClose(new IOException("closed"));
                    if (close != null) {
                        close.run();
                    }
                    return null;
                });
                Future<?> timeoutTask = executor.submit(() -> {
                    barrier.await();
                    validator.checkTimeouts(System.nanoTime() + TimeUnit.SECONDS.toNanos(4));
                    return null;
                });
                responseTask.get(3, TimeUnit.SECONDS);
                closeTask.get(3, TimeUnit.SECONDS);
                timeoutTask.get(3, TimeUnit.SECONDS);
                assertTrue(validation.isDone());
                assertEquals(1, completions.get(), "iteration " + iteration);
                assertFalse(validator.hasPendingChallenge());
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
