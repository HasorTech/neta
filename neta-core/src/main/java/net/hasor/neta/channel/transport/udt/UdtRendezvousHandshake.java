package net.hasor.neta.channel.transport.udt;

/** The symmetric UDT4 open retains each direction's own initial sequence. */
final class UdtRendezvousHandshake {
    private final int          socketType;
    private final int          socketId;
    private final int          localSequence;
    private final int          packetSize;
    private final int          window;
    private       UdtHandshake peer;
    private       boolean      complete;

    UdtRendezvousHandshake(int socketId, int localSequence, int packetSize, int window) {
        this(UdtHandshake.STREAM, socketId, localSequence, packetSize, window);
    }

    UdtRendezvousHandshake(int socketType, int socketId, int localSequence, int packetSize, int window) {
        this.socketType = socketType;
        this.socketId = socketId;
        this.localSequence = localSequence;
        this.packetSize = packetSize;
        this.window = window;
    }

    UdtHandshake request() {
        return response(0, UdtHandshake.RENDEZVOUS);
    }

    UdtHandshake receive(UdtHandshake incoming, boolean established) {
        if (incoming.type() == UdtHandshake.REQUEST || incoming.type() == UdtHandshake.REJECTED || (incoming.socketType() != this.socketType && !(incoming.type() == UdtHandshake.CONFIRMATION && incoming.socketType() == 0)) || (this.peer == null && incoming.type() == UdtHandshake.CONFIRMATION) || (this.peer != null && (this.peer.socketId() != incoming.socketId() || this.peer.initialSequence() != incoming.initialSequence()))) {
            return null;
        }
        if (this.peer == null)
            this.peer = incoming;
        if (incoming.type() == UdtHandshake.CONFIRMATION) {
            this.complete = true;
            return null;
        }
        if (established || incoming.type() == UdtHandshake.RESPONSE) {
            this.complete = true;
            return response(incoming.socketId(), UdtHandshake.CONFIRMATION);
        }
        return response(incoming.socketId(), UdtHandshake.RESPONSE);
    }

    private UdtHandshake response(int destination, int type) {
        return new UdtHandshake(this.socketType, destination, this.socketId, this.localSequence, this.packetSize, this.window, type, 0);
    }

    boolean canCompleteWith(int packetType, int payloadLength) {
        if (packetType == 0x80010000)
            return payloadLength == 0 || payloadLength == Integer.BYTES;
        if (packetType < 0 || payloadLength == 0 || payloadLength > Math.min(this.packetSize, this.peer.packetSize()) - 44)
            return false;
        return ((packetType - this.peer.initialSequence()) & Integer.MAX_VALUE) < UdtReceiveWindow.CAPACITY;
    }

    boolean isComplete() {
        return this.complete;
    }

    UdtHandshake peer() {
        return this.peer;
    }

    int localSequence() {
        return this.localSequence;
    }
}
