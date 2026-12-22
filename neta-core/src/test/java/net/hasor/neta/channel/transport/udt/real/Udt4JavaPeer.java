package net.hasor.neta.channel.transport.udt.real;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.barchart.udt.ExceptionUDT;
import com.barchart.udt.ResourceUDT;
import com.barchart.udt.SocketUDT;
import com.barchart.udt.TypeUDT;

/** Independent UDT4 peer using the Java binding already used by the Netty tests. */
final class Udt4JavaPeer {
    static final         int    CONNECT_CLOCK_STEP = 75;
    private static final Logger UDT_LOGGER         = Logger.getLogger("com.barchart.udt");

    static void configureLibraryLocation() {
        UDT_LOGGER.setLevel(Level.WARNING);
        if (System.getProperty(ResourceUDT.PROPERTY_LIBRARY_EXTRACT_LOCATION) == null) {
            ResourceUDT.setLibraryExtractLocation(Path.of("build", "udt-peer").toAbsolutePath().toString());
        }
    }

    static Process start(String role, int port) throws Exception {
        return start(role, Integer.toString(port));
    }

    static Process start(String... args) throws Exception {
        var entries = new LinkedHashSet<String>();
        for (ClassLoader loader = Udt4JavaPeer.class.getClassLoader(); loader != null; loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urls) {
                for (var url : urls.getURLs()) {
                    entries.add(Path.of(url.toURI()).toString());
                }
            }
        }
        entries.add(System.getProperty("java.class.path"));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", String.join(File.pathSeparator, entries), Udt4JavaPeer.class.getName()));
        command.addAll(Arrays.asList(args));
        return new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
    }

    public static void main(String[] args) throws Exception {
        String role = args[0];
        int port = Integer.parseInt(args[1]);
        if (role.endsWith("6")) {
            UdtIpv6Peer.exchange(role, port, args);
            return;
        }
        boolean messages = role.startsWith("message-");
        boolean rendezvous = role.endsWith("rendezvous");
        boolean listener = !(rendezvous || role.endsWith("client"));
        configureLibraryLocation();
        SocketUDT socket = new SocketUDT(messages ? TypeUDT.DATAGRAM : TypeUDT.STREAM);
        SocketUDT connected = socket;
        try {
            if (rendezvous)
                socket.setRendezvous(true);
            if (listener || rendezvous) {
                socket.bind(loopback(port));
                if (listener)
                    socket.listen(4);
                System.out.println(socket.getLocalInetPort());
            }
            if (listener) {
                connected = socket.accept();
            } else {
                long start = System.nanoTime();
                long wallStart = System.currentTimeMillis();
                try {
                    socket.connect(loopback(rendezvous ? Integer.parseInt(args[2]) : port));
                } catch (ExceptionUDT e) {
                    // Native UDT4 measures its connect timeout with gettimeofday. A host clock
                    // step can end connect before the first 250 ms retransmission.
                    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    long wallElapsed = System.currentTimeMillis() - wallStart;
                    if (role.equals("loss-client") && e.getError().getCode() == 1001 && elapsed < 250 && wallElapsed - elapsed >= 3000) {
                        System.err.printf("UDT clock step during connect: elapsed %d ms, wall %d ms%n", elapsed, wallElapsed);
                        System.exit(CONNECT_CLOCK_STEP);
                    }
                    if (role.equals("reject-client") && e.getError().getCode() == 1002)
                        return;
                    throw e;
                }
                if (role.equals("reject-client"))
                    throw new AssertionError("Expected handshake rejection");
            }
            if (messages) {
                exchangeMessages(connected, role);
            } else {
                boolean duplex = role.equals("shaped-duplex-server");
                int request = duplex ? 2 * 1024 * 1024 : role.startsWith("shaped-") ? 384 * 1024 : 16384;
                int response = args.length == 3 && !rendezvous ? Integer.parseInt(args[2]) : role.startsWith("shaped-") ? request : 32768;
                if (duplex)
                    writeStream(connected, payload(response, 84));
                readStream(connected, payload(request, 73));
                if (!duplex)
                    writeStream(connected, payload(response, 84));
            }
            int command = System.in.read();
            if (role.startsWith("lifecycle-") && command == 'E') {
                readStream(connected, new byte[] { 42 });
                writeStream(connected, new byte[] { 84 });
                command = System.in.read();
            }
            if (role.startsWith("lifecycle-") && command == 'R') {
                try {
                    connected.receive(new byte[1]);
                    throw new AssertionError("Expected peer shutdown");
                } catch (ExceptionUDT e) {
                    if (e.getError().getCode() != 2001)
                        throw e;
                }
            } else if (command != 1) {
                throw new IOException("Peer controller closed before exchange completed");
            }
        } finally {
            if (connected != socket && connected != null)
                connected.close();
            socket.close();
        }
    }

    private static void exchangeMessages(SocketUDT socket, String role) throws Exception {
        boolean expiry = role.startsWith("message-expiry-");
        boolean unordered = role.equals("message-unordered");
        boolean backpressure = role.equals("message-backpressure");
        if (!expiry && !unordered && !backpressure)
            readMessage(socket, 192 * 1024);
        readMessage(socket, 23);
        if (role.equals("message-expiry-peer"))
            writeMessage(socket, 16384, 91, 20, true);
        if (backpressure) {
            for (int i = 0; i < 4; i++) {
                writeMessage(socket, i == 0 ? 192 * 1024 : 3 * 1024 * 1024, 84 + i, -1, true);
            }
        } else {
            if (!expiry)
                writeMessage(socket, unordered ? 16384 : 192 * 1024, 84, -1, true);
            writeMessage(socket, 31, 84, -1, role.equals("message-expiry-peer"));
        }
    }

    private static void readMessage(SocketUDT socket, int size) throws Exception {
        byte[] buffer = new byte[192 * 1024];
        int count = socket.receive(buffer);
        if (count != size || !Arrays.equals(buffer, 0, count, payload(size, 73), 0, size)) {
            throw new AssertionError("Unexpected message, received " + count + " bytes, expected " + size);
        }
    }

    private static void writeMessage(SocketUDT socket, int size, int seed, int ttl, boolean ordered) throws Exception {
        socket.setMessageTimeTolLive(ttl);
        socket.setMessageIsOdered(ordered);
        if (socket.send(payload(size, seed)) != size)
            throw new IOException("Incomplete message write");
    }

    private static void readStream(SocketUDT socket, byte[] expected) throws Exception {
        byte[] received = new byte[expected.length];
        for (int offset = 0; offset < received.length; ) {
            int count = socket.receive(received, offset, received.length);
            if (count <= 0)
                throw new IOException("Stream ended after " + offset + " bytes");
            offset += count;
        }
        if (!Arrays.equals(received, expected))
            throw new AssertionError("Stream payload mismatch");
    }

    private static void writeStream(SocketUDT socket, byte[] data) throws Exception {
        for (int offset = 0; offset < data.length; ) {
            int count = socket.send(data, offset, data.length);
            if (count <= 0)
                throw new IOException("Stream write stopped after " + offset + " bytes");
            offset += count;
        }
    }

    static byte[] payload(int size, int seed) {
        byte[] data = new byte[size];
        new Random(seed).nextBytes(data);
        return data;
    }

    private static InetSocketAddress loopback(int port) {
        return new InetSocketAddress("127.0.0.1", port);
    }
}
