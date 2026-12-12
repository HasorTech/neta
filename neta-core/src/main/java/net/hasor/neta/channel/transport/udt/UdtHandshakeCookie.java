package net.hasor.neta.channel.transport.udt;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Stateless address validation before allocating a regular UDT4 connection. */
final class UdtHandshakeCookie {
    private final Mac mac;

    UdtHandshakeCookie() {
        try {
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            this.mac = Mac.getInstance("HmacSHA256");
            this.mac.init(new SecretKeySpec(key, "HmacSHA256"));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot initialize UDT handshake cookies", e);
        }
    }

    synchronized int issue(InetSocketAddress local, InetSocketAddress remote, UdtHandshake handshake) {
        return compute(local, remote, handshake, TimeUnit.NANOSECONDS.toMinutes(System.nanoTime()));
    }

    synchronized boolean verify(InetSocketAddress local, InetSocketAddress remote, UdtHandshake handshake) {
        long minute = TimeUnit.NANOSECONDS.toMinutes(System.nanoTime());
        return handshake.cookie() == compute(local, remote, handshake, minute) || handshake.cookie() == compute(local, remote, handshake, minute - 1);
    }

    private int compute(InetSocketAddress local, InetSocketAddress remote, UdtHandshake handshake, long minute) {
        this.mac.update(local.getAddress().getAddress());
        this.mac.update(remote.getAddress().getAddress());
        byte[] fields = ByteBuffer.allocate(32).putInt(handshake.socketType()).putInt(remote.getPort()).putInt(handshake.socketId()).putInt(handshake.initialSequence()).putInt(handshake.packetSize()).putInt(handshake.window()).putLong(minute).array();
        return ByteBuffer.wrap(this.mac.doFinal(fields)).getInt();
    }
}
