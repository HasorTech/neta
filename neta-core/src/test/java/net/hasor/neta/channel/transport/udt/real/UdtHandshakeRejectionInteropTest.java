package net.hasor.neta.channel.transport.udt.real;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.SoConnectException;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class UdtHandshakeRejectionInteropTest {
    @Test
    void nativeStreamClientReceivesRejectionFromMessageListener() throws Exception {
        var manager = new NetManager(new NetConfig());
        Process client = null;
        try {
            var config = new UdtSoConfig();
            config.setMessageMode(true);
            var listener = manager.bind(loopback(0), ProtoHelper.standard().build(), config);
            var accepted = new AtomicBoolean();
            listener.onAccept(ignored -> accepted.set(true));
            client = Udt4JavaPeer.start("reject-client", listener.getListenPort());
            assertTrue(client.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, client.exitValue());
            assertFalse(accepted.get());
        } finally {
            if (client != null)
                client.destroyForcibly();
            manager.shutdown();
        }
    }

    @Test
    void netaStreamClientReceivesRejectionFromNativeMessageListener() throws Exception {
        var manager = new NetManager(new NetConfig());
        var server = Udt4JavaPeer.start("message-server", 0);
        try {
            int port = Integer.parseInt(server.inputReader().readLine());
            var future = manager.connectAsync(loopback(port), ProtoHelper.standard().build(), new UdtSoConfig());
            var failure = assertThrows(ExecutionException.class, () -> future.get(3, TimeUnit.SECONDS));
            assertInstanceOf(SoConnectException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("rejected"));
        } finally {
            server.destroyForcibly();
            manager.shutdown();
        }
    }

    private static InetSocketAddress loopback(int port) {
        return new InetSocketAddress("127.0.0.1", port);
    }
}
