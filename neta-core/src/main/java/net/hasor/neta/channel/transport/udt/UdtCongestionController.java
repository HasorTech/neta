package net.hasor.neta.channel.transport.udt;

/** Optional congestion algorithm. A factory supplies one controller for each native UDT connection. */
public interface UdtCongestionController {
    default void onConnect(UdtCongestionContext context) {
    }

    default void onAcknowledge(UdtCongestionContext context, int nextExpected, int packetsAcknowledged) {
    }

    default void onLoss(UdtCongestionContext context, int firstLostSequence) {
    }

    default void onTimeout(UdtCongestionContext context) {
    }

    default void onPacketSent(UdtCongestionContext context, int sequence, int payloadBytes, boolean retransmission) {
    }

    default void onPacketReceived(UdtCongestionContext context, int sequence, int payloadBytes) {
    }

    default void onClose(UdtCongestionContext context) {
    }
}
