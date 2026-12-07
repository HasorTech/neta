package net.hasor.neta.channel.transport.udt;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** UDT4 stream and message socket handshake. */
record UdtHandshake(int socketType, int destination, int socketId, int initialSequence, int packetSize, int window, int type, int cookie) {
    static final         int RENDEZVOUS     = 0;
    static final         int STREAM         = 1;
    static final         int MESSAGE        = 2;
    static final         int REQUEST        = 1;
    static final         int RESPONSE       = -1;
    static final         int REJECTED       = 1002;
    static final         int CONFIRMATION   = -2;
    private static final int CONTROL_HEADER = 0x80000000;
    private static final int NATIVE_LENGTH  = 64;

    UdtHandshake(int destination, int socketId, int initialSequence, int packetSize, int window, int type, int cookie) {
        this(STREAM, destination, socketId, initialSequence, packetSize, window, type, cookie);
    }

    ByteBuffer encode(int timestamp, InetAddress peerAddress) {
        ByteBuffer data = ByteBuffer.allocate(NATIVE_LENGTH);
        data.putInt(CONTROL_HEADER).putInt(0).putInt(timestamp).putInt(this.destination);
        data.putInt(4).putInt(this.socketType).putInt(this.initialSequence).putInt(this.packetSize);
        data.putInt(this.window).putInt(this.type).putInt(this.socketId);
        data.putInt(this.cookie);
        ByteBuffer address = ByteBuffer.wrap(peerAddress.getAddress()).order(ByteOrder.LITTLE_ENDIAN);
        while (address.hasRemaining()) {
            data.putInt(address.getInt());
        }
        data.position(NATIVE_LENGTH);
        return data.flip();
    }

    static UdtHandshake decode(ByteBuffer datagram) {
        ByteBuffer data = datagram.slice().order(ByteOrder.BIG_ENDIAN);
        if (data.remaining() != NATIVE_LENGTH || data.getInt(0) != CONTROL_HEADER) {
            return null;
        }
        int sequence = data.getInt(24);
        int size = data.getInt(28);
        int window = data.getInt(32);
        int type = data.getInt(36);
        int socketId = data.getInt(40);
        int version = data.getInt(16);
        int socketType = data.getInt(20);
        boolean nativeConfirmation = type == CONFIRMATION && version == 0 && socketType == 0;
        if (!nativeConfirmation && (version != 4 || (socketType != STREAM && socketType != MESSAGE)))
            return null;
        if (sequence < 0 || size < 92 || size > 65535 || window <= 0 || socketId <= 0 || (type != REQUEST && type != RESPONSE && type != RENDEZVOUS && type != CONFIRMATION && type != REJECTED)) {
            return null;
        }
        return new UdtHandshake(socketType, data.getInt(12), socketId, sequence, size, window, type, data.getInt(44));
    }
}
