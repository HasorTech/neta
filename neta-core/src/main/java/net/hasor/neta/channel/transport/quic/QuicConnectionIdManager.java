/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;

/**
 * Manages Connection ID rotation and lifecycle.
 * <p>This corresponds to RFC 9000 Section 5.1 and covers NEW_CONNECTION_ID and RETIRE_CONNECTION_ID handling.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicConnectionIdManager {
    private static final Logger       logger = Logger.getLogger(QuicConnectionIdManager.class);
    private static final SecureRandom RANDOM = new SecureRandom();

    /** Locally issued CIDs indexed by sequence number. */
    private final        ConcurrentHashMap<Long, CidEntry> localCids                     = new ConcurrentHashMap<>();
    /** Peer-issued CIDs indexed by sequence number. */
    private final        ConcurrentHashMap<Long, CidEntry> remoteCids                    = new ConcurrentHashMap<>();
    /** Next local CID sequence number. */
    private              long                              nextLocalSeq                  = 1; // 0 is the initial CID
    static final         int                               LOCAL_ACTIVE_LIMIT            = QuicLocalTransportParameters.ACTIVE_CONNECTION_ID_LIMIT;
    private static final int                               RETIREMENT_LIMIT              = 2 * LOCAL_ACTIVE_LIMIT;
    private final        Map<Long, byte[]>                 pendingRetirements            = new HashMap<>();
    private static final int                               MAX_DISCONTIGUOUS_RETIREMENTS = 64;
    private final        TreeSet<Long>                     retiredPeerSequences          = new TreeSet<>();
    private              long                              peerCidRetiredThrough         = -1;
    /** Connection ID length in bytes. */
    private final        int                               cidLength;
    /** Largest Retire Prior To value received from the peer. */
    private volatile     long                              remoteRetirePriorTo           = 0;
    /** Default active connection ID limit. */
    private static final int                               LOCAL_ISSUANCE_TARGET         = 2;
    // RFC 9000 §5.1.1 allows bounding lifetime issuance. Remember issued values to avoid reuse.
    private static final int                               MAX_ISSUED_IDS                = 4096;
    private final        Set<ByteBuffer>                   issuedLocalIds                = new HashSet<>();
    private              Function<byte[], byte[]>          reserveLocalRoute;
    private              Consumer<byte[]>                  removeRoute;
    private              Function<byte[], byte[]>          localResetToken               = cid -> generateResetToken();
    private final        boolean                           peerUsesZeroLengthCid;
    private              QuicResetRoutes<QuicChannelAsync> resetRoutes;
    private              QuicChannelAsync                  resetOwner;
    private              boolean                           closed;
    /** Sequence number of the active peer CID currently used on the sending path. */
    private volatile     long                              activeRemoteCidSeq            = 0;

    /**
     * Creates the manager from the initial local and peer CIDs.
     */
    QuicConnectionIdManager(byte[] localCid, byte[] remoteCid, int cidLength) {
        this(localCid, remoteCid, cidLength, null, null, null, null, null);
    }

    QuicConnectionIdManager(byte[] localCid, byte[] remoteCid, int cidLength, byte[] initialToken, SocketAddress initialUsedAddress, DatagramChannel initialSocket, byte[] preferredCid, byte[] preferredToken) {
        this.cidLength = cidLength;
        this.peerUsesZeroLengthCid = ArrayUtils.isEmpty(remoteCid);
        // Register the initial CID under sequence number 0.
        CidEntry localEntry = new CidEntry(0, localCid, generateResetToken());
        this.localCids.put(0L, localEntry);
        this.issuedLocalIds.add(ByteBuffer.wrap(localCid));
        if (remoteCid != null) {
            CidEntry remoteEntry = new CidEntry(0, remoteCid, initialToken);
            remoteEntry.usedAddress = initialUsedAddress;
            remoteEntry.usedSocket = initialSocket;
            this.remoteCids.put(0L, remoteEntry);
        }
        if (preferredCid != null) {
            this.remoteCids.put(1L, new CidEntry(1, preferredCid, preferredToken));
        }
    }

    /**
     * Builds a NEW_CONNECTION_ID frame.
     */
    private static byte[] buildNewConnectionIdFrame(long seqNum, byte[] cid, byte[] resetToken) {
        byte[] frame = new byte[1 + QuicVarInt.encodedLength(seqNum) + 2 + cid.length + 16];
        frame[0] = QuicFrameType.NEW_CONNECTION_ID;
        int pos = 1 + QuicVarInt.encodeTo(frame, 1, seqNum);
        frame[pos++] = 0; // Retire Prior To
        frame[pos++] = (byte) cid.length;
        System.arraycopy(cid, 0, frame, pos, cid.length);
        pos += cid.length;
        if (resetToken != null && resetToken.length == 16) {
            System.arraycopy(resetToken, 0, frame, pos, 16);
        }
        return frame;
    }

    /**
     * Builds a RETIRE_CONNECTION_ID frame.
     */
    private static byte[] buildRetireConnectionIdFrame(long seqNum) {
        byte[] frame = new byte[1 + QuicVarInt.encodedLength(seqNum)];
        frame[0] = QuicFrameType.RETIRE_CONNECTION_ID;
        QuicVarInt.encodeTo(frame, 1, seqNum);
        return frame;
    }

    /**
     * Generates a stateless reset token.
     */
    private static byte[] generateResetToken() {
        byte[] token = new byte[16];
        RANDOM.nextBytes(token);
        return token;
    }

    /**
     * Issues a new local Connection ID.
     * @return returns null if doing so would exceed the peer limit; otherwise returns the matching NEW_CONNECTION_ID frame
     */
    synchronized byte[] issueNewConnectionId() {
        if (this.closed || this.cidLength == 0 || this.localCids.size() >= LOCAL_ISSUANCE_TARGET || this.issuedLocalIds.size() >= MAX_ISSUED_IDS) {
            return null;
        }
        byte[] candidate = new byte[this.cidLength];
        for (int attempt = 0; attempt < 32; attempt++) {
            RANDOM.nextBytes(candidate);
            if (previouslyIssued(candidate)) {
                continue;
            }
            byte[] reserved = this.reserveLocalRoute == null ? candidate : this.reserveLocalRoute.apply(candidate);
            if (reserved != null) {
                return recordLocalId(reserved);
            }
        }
        return null;
    }

    synchronized boolean previouslyIssued(byte[] cid) {
        return this.issuedLocalIds.contains(ByteBuffer.wrap(cid));
    }

    synchronized void setLocalRoutes(Predicate<byte[]> register, Consumer<byte[]> remove, Function<byte[], byte[]> token) {
        setLocalRouteAllocator(register == null ? null : cid -> register.test(cid) ? cid : null, remove, token);
    }

    synchronized void setLocalRouteAllocator(Function<byte[], byte[]> reserve, Consumer<byte[]> remove, Function<byte[], byte[]> token) {
        if (this.closed) {
            return;
        }
        this.reserveLocalRoute = reserve;
        this.removeRoute = remove;
        this.localResetToken = token;
    }

    private byte[] recordLocalId(byte[] newCid) {
        byte[] resetToken;
        try {
            resetToken = this.localResetToken.apply(newCid);
        } catch (RuntimeException | Error failure) {
            if (this.reserveLocalRoute != null && this.removeRoute != null) {
                try {
                    this.removeRoute.accept(newCid);
                } catch (Throwable cleanup) {
                    if (cleanup != failure) {
                        failure.addSuppressed(cleanup);
                    }
                }
            }
            throw failure;
        }
        long seq = this.nextLocalSeq++;
        this.issuedLocalIds.add(ByteBuffer.wrap(newCid));
        this.localCids.put(seq, new CidEntry(seq, newCid, resetToken));
        logger.info("Issued new local CID seq=" + seq + ", cid=" + QuicCrypto.bytesToHex(newCid));
        return buildNewConnectionIdFrame(seq, newCid, resetToken);
    }

    /**
     * Processes a received NEW_CONNECTION_ID frame.
     * @return list of RETIRE_CONNECTION_ID frames that should be sent back
     */
    synchronized List<byte[]> onNewConnectionId(long sequenceNumber, long retirePriorTo, byte[] connectionId, byte[] resetToken) throws QuicException {
        if (this.closed) {
            return List.of();
        }
        if (retirePriorTo > sequenceNumber || connectionId.length == 0 || connectionId.length > 20) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid NEW_CONNECTION_ID fields");
        }
        if (this.peerUsesZeroLengthCid) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Peer uses a zero-length connection ID");
        }
        if (sequenceNumber < this.remoteRetirePriorTo) {
            if (this.pendingRetirements.containsKey(sequenceNumber)) {
                return List.of();
            }
            requireRetirementCapacity(1);
            return List.of(recordRetirement(sequenceNumber));
        }

        boolean retired = sequenceNumber <= this.peerCidRetiredThrough || this.retiredPeerSequences.contains(sequenceNumber);
        if (retired && retirePriorTo <= this.remoteRetirePriorTo) {
            return List.of();
        }
        CidEntry existing = this.remoteCids.get(sequenceNumber);
        long floor = Math.max(retirePriorTo, this.remoteRetirePriorTo);
        int remaining = existing == null && !retired ? 1 : 0;
        int retiring = 0;
        for (CidEntry entry : this.remoteCids.values()) {
            if (entry.sequenceNumber >= floor) {
                remaining++;
            } else {
                retiring++;
            }
            if (entry == existing) {
                if (!Arrays.equals(entry.cid, connectionId) || entry.resetToken != null && !Arrays.equals(entry.resetToken, resetToken)) {
                    throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Conflicting connection ID sequence");
                }
            } else if (Arrays.equals(entry.cid, connectionId)) {
                throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Connection ID reused under another sequence");
            } else if (entry.resetToken != null && MessageDigest.isEqual(entry.resetToken, resetToken)) {
                throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Stateless reset token reused for another connection ID");
            }
        }
        if (remaining > LOCAL_ACTIVE_LIMIT) {
            throw new QuicException(QuicErrorCode.CONNECTION_ID_LIMIT_ERROR, "Peer exceeded active_connection_id_limit");
        }
        requireRetirementCapacity(retiring);
        if (existing == null && !retired) {
            this.remoteCids.put(sequenceNumber, new CidEntry(sequenceNumber, connectionId, resetToken));
        }
        if (existing != null && existing.resetToken == null) {
            existing.resetToken = resetToken;
            updateResetRoute(existing, true);
        }
        List<byte[]> retireFrames = new ArrayList<>();
        if (floor > this.remoteRetirePriorTo) {
            this.remoteRetirePriorTo = floor;
            this.retiredPeerSequences.headSet(floor).clear();
            this.peerCidRetiredThrough = Math.max(this.peerCidRetiredThrough, floor - 1);
            mergeRetiredPeerSequences();
            this.remoteCids.entrySet().removeIf(entry -> {
                if (entry.getKey() >= floor) {
                    return false;
                }
                updateResetRoute(entry.getValue(), false);
                retireFrames.add(recordRetirement(entry.getKey()));
                return true;
            });
        }
        return retireFrames;
    }

    synchronized List<byte[]> retireUnusedPathCids(BiPredicate<DatagramChannel, SocketAddress> retainedPath) {
        return retireUnusedPathCidsWithLocal((socket, local, remote) -> retainedPath.test(socket, remote));
    }

    synchronized List<byte[]> retireUnusedPathCidsWithLocal(PathPredicate retainedPath) {
        if (this.closed || this.peerUsesZeroLengthCid) {
            return List.of();
        }
        List<byte[]> retireFrames = new ArrayList<>();
        // Retire in sequence order so consecutive retirements can use a single boundary.
        for (long sequence : new TreeSet<>(this.remoteCids.keySet())) {
            if (this.pendingRetirements.size() == RETIREMENT_LIMIT) {
                break;
            }
            CidEntry entry = this.remoteCids.get(sequence);
            if (sequence == this.activeRemoteCidSeq || entry.usedAddress == null || retainedPath.test(entry.usedSocket, entry.usedLocal, entry.usedAddress) || this.retiredPeerSequences.size() == MAX_DISCONTIGUOUS_RETIREMENTS && sequence > this.peerCidRetiredThrough + 1) {
                continue;
            }
            this.retiredPeerSequences.add(sequence);
            mergeRetiredPeerSequences();
            this.remoteCids.remove(sequence);
            updateResetRoute(entry, false);
            retireFrames.add(recordRetirement(sequence));
        }
        return retireFrames;
    }

    private void mergeRetiredPeerSequences() {
        while (this.retiredPeerSequences.remove(this.peerCidRetiredThrough + 1)) {
            this.peerCidRetiredThrough++;
        }
    }

    private void requireRetirementCapacity(int retiring) throws QuicException {
        if (retiring > RETIREMENT_LIMIT - this.pendingRetirements.size()) {
            throw new QuicException(QuicErrorCode.CONNECTION_ID_LIMIT_ERROR, "Too many unacknowledged connection ID retirements");
        }
    }

    private byte[] recordRetirement(long sequence) {
        byte[] frame = buildRetireConnectionIdFrame(sequence);
        this.pendingRetirements.put(sequence, frame);
        return frame;
    }

    synchronized boolean acknowledgeRetirement(byte[] frame) {
        return this.pendingRetirements.remove(QuicVarInt.decode(frame, 1)[0], frame);
    }

    synchronized boolean isPendingRetirement(byte[] frame) {
        return this.pendingRetirements.get(QuicVarInt.decode(frame, 1)[0]) == frame;
    }

    /**
     * Processes a received RETIRE_CONNECTION_ID frame.
     * @return returns a replacement NEW_CONNECTION_ID frame if a new CID should be issued
     */
    synchronized byte[] onRetireConnectionId(long sequenceNumber, byte[] destinationCid) throws QuicException {
        if (this.cidLength == 0 || sequenceNumber >= this.nextLocalSeq) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Peer retired an unissued connection ID");
        }
        CidEntry current = this.localCids.get(sequenceNumber);
        if (current != null && Arrays.equals(current.cid, destinationCid)) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Peer retired the packet destination connection ID");
        }
        CidEntry removed = this.localCids.remove(sequenceNumber);
        if (removed != null) {
            if (this.removeRoute != null) {
                this.removeRoute.accept(removed.cid);
            }
            logger.info("Local CID seq=" + sequenceNumber + " retired by peer");
            // Issue a replacement CID.
            return issueNewConnectionId();
        }

        return null;
    }

    /**
     * Returns the active peer CID currently used when sending packets.
     */
    synchronized byte[] getActiveRemoteCid() {
        CidEntry entry = this.remoteCids.get(this.activeRemoteCidSeq);
        return (entry != null) ? entry.cid : null;
    }

    synchronized boolean hasUnusedRemoteCids(int required) {
        for (CidEntry entry : this.remoteCids.values()) {
            if (entry.usedAddress == null && entry.sequenceNumber != this.activeRemoteCidSeq && --required == 0) {
                return true;
            }
        }
        return false;
    }

    /** Rotates to an unused peer CID or one previously used on this path. */
    synchronized byte[] rotateRemoteCid(DatagramChannel socket, SocketAddress address) {
        return rotateRemoteCid(socket, null, address);
    }

    synchronized byte[] rotateRemoteCid(DatagramChannel socket, SocketAddress local, SocketAddress address) {
        CidEntry selected = null;
        for (CidEntry entry : this.remoteCids.values()) {
            if (entry.sequenceNumber != this.activeRemoteCidSeq && (entry.usedAddress == null || entry.usedSocket == socket && Objects.equals(entry.usedLocal, local) && Objects.equals(entry.usedAddress, address)) && (selected == null || entry.sequenceNumber < selected.sequenceNumber)) {
                selected = entry;
            }
        }
        if (selected != null) {
            this.activeRemoteCidSeq = selected.sequenceNumber;
        }
        return getActiveRemoteCid();
    }

    // ── Frame-related helpers ─────────────────────────────────────────

    /**
     * Locates a CID already used at this address, or an unused spare CID.
     */
    synchronized byte[] cidForPeerAddress(DatagramChannel socket, SocketAddress address, boolean makeActive) {
        return cidForPeerAddress(socket, null, address, makeActive);
    }

    synchronized byte[] cidForPeerAddress(DatagramChannel socket, SocketAddress local, SocketAddress address, boolean makeActive) {
        CidEntry candidate = null;
        for (CidEntry entry : this.remoteCids.values()) {
            if (entry.usedSocket == socket && Objects.equals(entry.usedLocal, local) && address.equals(entry.usedAddress)) {
                candidate = entry;
                break;
            }
            if (candidate == null && entry.usedAddress == null && entry.sequenceNumber != this.activeRemoteCidSeq) {
                candidate = entry;
            }
        }
        if (candidate != null && makeActive) {
            this.activeRemoteCidSeq = candidate.sequenceNumber;
        }
        return candidate == null ? null : candidate.cid;
    }

    synchronized void recordCidSent(byte[] cid, DatagramChannel socket, SocketAddress address) {
        recordCidSent(cid, socket, null, address);
    }

    synchronized void recordCidSent(byte[] cid, DatagramChannel socket, SocketAddress local, SocketAddress address) {
        for (CidEntry entry : this.remoteCids.values()) {
            if (Arrays.equals(entry.cid, cid)) {
                recordAddress(entry, socket, local, address);
                return;
            }
        }
    }

    synchronized void recordActiveCidSent(DatagramChannel socket, SocketAddress address) {
        recordActiveCidSent(socket, null, address);
    }

    synchronized void recordActiveCidSent(DatagramChannel socket, SocketAddress local, SocketAddress address) {
        CidEntry entry = this.remoteCids.get(this.activeRemoteCidSeq);
        if (entry != null) {
            recordAddress(entry, socket, local, address);
        }
    }

    synchronized void setResetRoutes(QuicResetRoutes<QuicChannelAsync> routes, QuicChannelAsync owner) {
        if (!this.closed) {
            this.resetRoutes = routes;
            this.resetOwner = owner;
            this.remoteCids.values().forEach(entry -> updateResetRoute(entry, true));
        }
    }

    synchronized void setInitialLocal(SocketAddress local) {
        CidEntry initial = this.remoteCids.get(0L);
        if (initial != null) {
            initial.usedLocal = local;
        }
    }

    private void recordAddress(CidEntry entry, DatagramChannel socket, SocketAddress local, SocketAddress address) {
        if (entry.usedSocket != socket || !Objects.equals(entry.usedLocal, local) || !Objects.equals(entry.usedAddress, address)) {
            updateResetRoute(entry, false);
            entry.usedAddress = address;
            entry.usedSocket = socket;
            entry.usedLocal = local;
            updateResetRoute(entry, true);
        }
    }

    interface PathPredicate {
        boolean test(DatagramChannel socket, SocketAddress local, SocketAddress remote);
    }

    private void updateResetRoute(CidEntry entry, boolean add) {
        if (this.resetRoutes != null && entry.usedAddress != null && entry.resetToken != null) {
            if (add) {
                this.resetRoutes.register(entry.usedAddress, entry.resetToken, this.resetOwner);
            } else {
                this.resetRoutes.remove(entry.usedAddress, entry.resetToken, this.resetOwner);
            }
        }
    }

    synchronized boolean isStatelessReset(byte[] resetToken, SocketAddress source) {
        if (this.closed || resetToken == null || resetToken.length != 16) {
            return false;
        }

        for (CidEntry entry : this.remoteCids.values()) {
            if (source != null && source.equals(entry.usedAddress) && entry.resetToken != null && MessageDigest.isEqual(entry.resetToken, resetToken)) {
                return true;
            }
        }

        return false;
    }

    // ── Internal helpers ──────────────────────────────────────────────

    synchronized Runnable closeLocalRoutes() {
        this.closed = true;
        if (this.resetRoutes != null) {
            this.remoteCids.values().forEach(entry -> updateResetRoute(entry, false));
            this.resetRoutes = null;
            this.resetOwner = null;
        }
        this.remoteCids.clear();
        this.pendingRetirements.clear();
        this.retiredPeerSequences.clear();
        this.issuedLocalIds.clear();
        this.localResetToken = null;
        Consumer<byte[]> remove = this.removeRoute;
        this.removeRoute = null;
        this.reserveLocalRoute = null;
        List<byte[]> routes = remove == null ? List.of() : this.localCids.values().stream().map(entry -> entry.cid).toList();
        this.localCids.clear();
        return remove == null ? null : () -> routes.forEach(remove);
    }

    synchronized boolean acceptsShortHeader(byte[] datagram) {
        if (datagram.length < 1 + this.cidLength) {
            return false;
        }
        for (CidEntry entry : this.localCids.values()) {
            if (Arrays.equals(datagram, 1, 1 + this.cidLength, entry.cid, 0, entry.cid.length)) {
                return true;
            }
        }
        return false;
    }

    /**
     * CID entry.
     */
    private static final class CidEntry {
        final long   sequenceNumber;
        final byte[] cid;
        byte[]          resetToken;
        SocketAddress   usedAddress;
        SocketAddress   usedLocal;
        DatagramChannel usedSocket;

        CidEntry(long sequenceNumber, byte[] cid, byte[] resetToken) {
            this.sequenceNumber = sequenceNumber;
            this.cid = cid;
            this.resetToken = resetToken;
        }
    }
}
