package net.hasor.neta.channel.transport.quic;
import java.security.SecureRandom;
import java.util.Arrays;
import org.bouncycastle.crypto.fpe.FPEFF1Engine;
import org.bouncycastle.crypto.params.FPEParameters;
import org.bouncycastle.crypto.params.KeyParameter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicConnectionIdIssuerTest {
    @ParameterizedTest
    @ValueSource(ints = { 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 })
    void counterMatchesIndependentFf1AndPreservesLiveTokenAcrossWrap(int length) {
        var random = new SecureRandom();
        byte[] key = new byte[16];
        random.nextBytes(key);
        var entropy = new SecureRandom() {
            @Override
            public void nextBytes(byte[] bytes) {
                assertEquals(key.length, bytes.length);
                System.arraycopy(key, 0, bytes, 0, bytes.length);
            }
        };
        var reference = new FPEFF1Engine();
        reference.init(true, new FPEParameters(new KeyParameter(key), 256, new byte[0]));
        byte[] zero = new byte[length];
        byte[] first = permute(reference, zero);
        var issuer = new QuicConnectionIdIssuer(length, entropy);
        try {
            assertEquals(0, issuer.tokenGeneration(first));
            assertArrayEquals(first, issuer.issue(cid -> false));
            assertEquals(1, issuer.tokenGeneration(first));
        } finally {
            issuer.close();
        }
        assertThrows(IllegalStateException.class, () -> issuer.tokenGeneration(first));

        byte[] middleCounter = new byte[length];
        random.nextBytes(middleCounter);
        middleCounter[0] = 0x7d;
        byte[] middle = permute(reference, middleCounter);
        var middleIssuer = new QuicConnectionIdIssuer(length, entropy, middleCounter);
        try {
            assertEquals(0, middleIssuer.tokenGeneration(middle));
            assertArrayEquals(middle, middleIssuer.issue(cid -> false));
            assertEquals(1, middleIssuer.tokenGeneration(middle));
        } finally {
            middleIssuer.close();
        }

        byte[] finalCounter = new byte[length];
        Arrays.fill(finalCounter, (byte) 0xff);
        byte[] last = permute(reference, finalCounter);
        var windingDown = new QuicConnectionIdIssuer(length, entropy, finalCounter);
        try {
            // Starting at the final counter models a listener that already issued the first CID.
            assertEquals(1, windingDown.tokenGeneration(first));
            assertArrayEquals(last, windingDown.issue(cid -> false));
            byte[] second = windingDown.issue(cid -> Arrays.equals(cid, first));
            assertFalse(Arrays.equals(first, second));
            assertEquals(1, windingDown.tokenGeneration(first));
            assertEquals(1, windingDown.tokenGeneration(last));
            assertEquals(2, windingDown.tokenGeneration(second));
            assertArrayEquals(first, windingDown.issue(cid -> false));
            assertEquals(2, windingDown.tokenGeneration(first));
        } finally {
            windingDown.close();
        }
    }

    private static byte[] permute(FPEFF1Engine engine, byte[] counter) {
        byte[] cid = new byte[counter.length];
        engine.processBlock(counter, 0, counter.length, cid, 0);
        return cid;
    }
}
