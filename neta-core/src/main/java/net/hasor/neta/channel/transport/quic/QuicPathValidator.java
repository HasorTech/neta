/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.cobble.concurrent.future.BasicFuture;

/**
 * Handles PATH_CHALLENGE and PATH_RESPONSE frames for path validation and migration.
 * <p>This corresponds to RFC 9000 Section 8.2.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicPathValidator {
    private static final SecureRandom RANDOM = new SecureRandom();

    static final int               MIN_PATH_DATAGRAM = 1200;
    private      byte[]            challenge;
    private      byte[]            firstChallenge;
    private      long              firstSentNanos;
    private      int               firstSentSize;
    private      long              sentNanos;
    private      long              deadlineNanos;
    private      long              timeoutNanos;
    private      int               sentSize;
    private      boolean           antAmpActive;
    private      boolean           validated         = true;
    private      long              antAmpBytesIn;
    private      long              antAmpBytesSent;
    private      Runnable          onTimeoutCallback;
    private      BasicFuture<Long> validationFuture;

    /**
     * Builds a PATH_CHALLENGE frame.
     */
    static byte[] buildPathChallengeFrame(byte[] data) {
        return pathFrame(QuicFrameType.PATH_CHALLENGE, data);
    }

    private static byte[] pathFrame(int type, byte[] data) {
        byte[] frame = new byte[9];
        frame[0] = (byte) type;
        System.arraycopy(data, 0, frame, 1, 8);
        return frame;
    }

    /**
     * Starts a path validation attempt.
     * @return returns the full PATH_CHALLENGE frame bytes
     */
    byte[] initiateChallenge(BasicFuture<Long> completionFuture, long ptoMillis) {
        ChallengeAttempt attempt = prepareChallenge(completionFuture, ptoMillis);
        attempt.cancelPrevious();
        return attempt.frame;
    }

    /** Installs a new challenge and detaches the old future for notification outside enclosing locks. */
    synchronized ChallengeAttempt prepareChallenge(BasicFuture<Long> completionFuture, long ptoMillis) {
        BasicFuture<Long> previous = this.validationFuture;
        this.validationFuture = completionFuture;
        // Three times the larger of the current and initial PTO (RFC 9000 §8.2.4).
        long pto = Math.min(Long.MAX_VALUE / 3_000_000, Math.max(1, ptoMillis));
        this.timeoutNanos = 3 * TimeUnit.MILLISECONDS.toNanos(pto);
        return new ChallengeAttempt(newChallenge(), previous == completionFuture ? null : previous);
    }

    static final class ChallengeAttempt {
        final         byte[]            frame;
        private final BasicFuture<Long> previous;

        private ChallengeAttempt(byte[] frame, BasicFuture<Long> previous) {
            this.frame = frame;
            this.previous = previous;
        }

        void cancelPrevious() {
            if (this.previous != null) {
                this.previous.cancel();
            }
        }
    }

    private byte[] newChallenge() {
        this.firstChallenge = null;
        this.deadlineNanos = System.nanoTime() + this.timeoutNanos;
        return replaceChallenge();
    }

    private byte[] replaceChallenge() {
        byte[] data = randomChallengeData();
        this.challenge = buildPathChallengeFrame(data);
        this.sentSize = 0;
        return this.challenge;
    }

    static byte[] randomChallengeData() {
        byte[] data = new byte[8];
        RANDOM.nextBytes(data);
        return data;
    }

    synchronized byte[] prepareProbeRetry(long nowNanos) {
        if (this.challenge == null || this.firstChallenge != null || this.sentSize == 0 || nowNanos - this.sentNanos < this.timeoutNanos / 3 || nowNanos - this.deadlineNanos >= 0) {
            return null;
        }
        this.firstChallenge = this.challenge;
        this.firstSentNanos = this.sentNanos;
        this.firstSentSize = this.sentSize;
        return replaceChallenge();
    }

    synchronized boolean isCurrentChallenge(byte[] frame) {
        return this.challenge == frame;
    }

    synchronized boolean hasPendingChallenge() {
        return this.challenge != null;
    }

    synchronized byte[] recordPendingChallengeSend(int datagramSize) {
        if (this.challenge == null) {
            return null;
        }
        challengeSent(this.challenge, datagramSize);
        return this.challenge.clone();
    }

    synchronized int sentChallengeSize() {
        return this.sentSize;
    }

    synchronized void reduceSentChallengeSize(int confirmedSize) {
        this.sentSize = Math.min(this.sentSize, confirmedSize);
    }

    synchronized void challengeSent(byte[] frame, int datagramSize) {
        if (isCurrentChallenge(frame)) {
            this.sentNanos = System.nanoTime();
            this.sentSize = datagramSize;
        }
    }

    /**
     * Enables anti-amplification limits when path migration starts and registers a timeout callback.
     */
    synchronized boolean awaitingAddressValidation() {
        return this.antAmpActive;
    }

    synchronized boolean isValidated() {
        return this.validated;
    }

    void onMigrationStart(Runnable onTimeout) {
        onMigrationStart(onTimeout, false);
    }

    void onMigrationStart(Runnable onTimeout, boolean retainPathCredit) {
        Runnable cancellation = prepareMigrationStart(onTimeout, retainPathCredit);
        if (cancellation != null) {
            cancellation.run();
        }
    }

    /** Starts migration and detaches cancellation of a superseded attempt. */
    synchronized Runnable prepareMigrationStart(Runnable onTimeout, boolean retainPathCredit) {
        this.challenge = null;
        this.firstChallenge = null;
        BasicFuture<Long> previous = this.validationFuture;
        this.validationFuture = null;
        this.antAmpActive = true;
        this.validated = false;
        if (!retainPathCredit) {
            this.antAmpBytesIn = 0;
            this.antAmpBytesSent = 0;
        }
        this.onTimeoutCallback = onTimeout;
        return previous == null ? null : previous::cancel;
    }

    /**
     * Records incoming bytes on an unvalidated path.
     */
    synchronized void recordIncoming(int bytes) {
        if (this.antAmpActive && bytes > 0) {
            this.antAmpBytesIn = Math.min(Long.MAX_VALUE / 3, this.antAmpBytesIn + bytes);
        }
    }

    /**
     * Returns whether sending the given number of bytes is still allowed under the anti-amplification limit.
     */
    synchronized boolean canSendBytes(int bytes) {
        if (bytes < 0) {
            return false;
        }
        if (!this.antAmpActive) {
            return true;
        }

        return bytes <= this.antAmpBytesIn * 3L - this.antAmpBytesSent;
    }

    /**
     * Records outgoing bytes on an unvalidated path.
     */
    synchronized void recordOutgoing(int bytes) {
        if (this.antAmpActive && bytes > 0) {
            this.antAmpBytesSent += bytes;
        }
    }

    synchronized boolean matchesSentChallenge(byte[] responseData) {
        return (this.sentSize > 0 && matchesChallenge(this.challenge, responseData)) || matchesChallenge(this.firstChallenge, responseData);
    }

    private static boolean matchesChallenge(byte[] challenge, byte[] responseData) {
        return challenge != null && responseData != null && responseData.length == 8 && Arrays.equals(challenge, 1, 9, responseData, 0, 8);
    }

    /**
     * A response is committed under the validator monitor. Completion may invoke application
     * listeners and therefore must be performed after releasing any enclosing connection lock.
     */
    static final class ResponseResult {
        final         byte[]            challenge;
        private final BasicFuture<Long> future;
        private final long              rtt;

        private ResponseResult(byte[] challenge, BasicFuture<Long> future, long rtt) {
            this.challenge = challenge;
            this.future = future;
            this.rtt = rtt;
        }

        void complete() {
            if (this.future != null) {
                this.future.completed(this.rtt);
            }
        }
    }

    /**
     * Commits a matching response and detaches the completion notification. Returns null for an
     * unrelated response. A short challenge yields a replacement challenge without completing
     * the validation future.
     */
    synchronized ResponseResult preparePathResponse(byte[] responseData) {
        if (!matchesSentChallenge(responseData)) {
            return null;
        }
        this.antAmpActive = false;
        boolean firstMatched = matchesChallenge(this.firstChallenge, responseData);
        if ((firstMatched ? this.firstSentSize : this.sentSize) < MIN_PATH_DATAGRAM) {
            // An expanded challenge may already be outstanding on this path.
            if (firstMatched && this.sentSize >= MIN_PATH_DATAGRAM || !firstMatched && this.firstChallenge != null && this.firstSentSize >= MIN_PATH_DATAGRAM) {
                return new ResponseResult(null, null, 0);
            }
            return new ResponseResult(newChallenge(), null, 0);
        }
        this.validated = true;
        long rtt = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - (firstMatched ? this.firstSentNanos : this.sentNanos));
        BasicFuture<Long> future = this.validationFuture;
        this.validationFuture = null;
        this.challenge = null;
        this.firstChallenge = null;
        this.onTimeoutCallback = null;
        return new ResponseResult(null, future, rtt);
    }

    /** Returns a fresh challenge when the address was validated by a datagram smaller than 1200 bytes. */
    byte[] onPathResponse(byte[] responseData) {
        ResponseResult result = preparePathResponse(responseData);
        if (result == null) {
            return null;
        }
        result.complete();
        return result.challenge;
    }

    /**
     * Processes a PATH_CHALLENGE frame received from the peer.
     * @return returns the PATH_RESPONSE frame bytes that should be sent back
     */
    byte[] onPathChallenge(byte[] challengeData) {
        if (challengeData == null || challengeData.length != 8) {
            return null;
        }
        return pathFrame(QuicFrameType.PATH_RESPONSE, challengeData);
    }

    synchronized boolean challengeExpired(long nowNanos) {
        return this.challenge != null && nowNanos - this.deadlineNanos >= 0;
    }

    void checkTimeouts(long nowNanos) {
        BasicFuture<Long> future;
        Runnable callback;
        synchronized (this) {
            if (!challengeExpired(nowNanos)) {
                return;
            }
            this.challenge = null;
            this.firstChallenge = null;
            future = this.validationFuture;
            this.validationFuture = null;
            callback = this.onTimeoutCallback;
            this.onTimeoutCallback = null;
        }
        try {
            if (future != null) {
                future.failed(new TimeoutException("QUIC path validation timed out"));
            }
        } finally {
            if (callback != null) {
                callback.run();
            }
        }
    }

    /**
     * Clears the active challenge and detaches its future atomically. Run the returned
     * notification outside enclosing locks, because future listeners can invoke user code.
     */
    synchronized Runnable prepareClose(Throwable cause) {
        this.challenge = null;
        this.firstChallenge = null;
        this.onTimeoutCallback = null;
        BasicFuture<Long> future = this.validationFuture;
        this.validationFuture = null;
        return future == null ? null : () -> future.failed(cause);
    }

    void close(Throwable cause) {
        Runnable completion = prepareClose(cause);
        if (completion != null) {
            completion.run();
        }
    }
}
