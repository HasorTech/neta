package net.hasor.neta.channel.transport.quic;
import java.util.Map;
import java.util.Objects;
import static net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds.*;

/** One replayable application write to submit on each client connection using this configuration. */
public sealed class QuicEarlyData permits QuicEarlyData.Stream {
    enum Mode {
        BIDIRECTIONAL,
        UNIDIRECTIONAL,
        DATAGRAM
    }

    final Mode    mode;
    final byte[]  payload;
    final boolean fin;

    private QuicEarlyData(Mode mode, byte[] payload, boolean fin) {
        this.mode = mode;
        this.payload = payload;
        this.fin = fin;
    }

    public static Stream bidirectional(byte[] payload) {
        return new Stream(Mode.BIDIRECTIONAL, Objects.requireNonNull(payload).clone(), false);
    }

    public static Stream unidirectional(byte[] payload) {
        return new Stream(Mode.UNIDIRECTIONAL, Objects.requireNonNull(payload).clone(), false);
    }

    public static QuicEarlyData datagram(byte[] payload) {
        return new QuicEarlyData(Mode.DATAGRAM, Objects.requireNonNull(payload).clone(), false);
    }

    public static final class Stream extends QuicEarlyData {
        private Stream(Mode mode, byte[] payload, boolean fin) {
            super(mode, payload, fin);
        }

        public Stream fin() {
            return this.fin ? this : new Stream(this.mode, this.payload, true);
        }
    }

    long streamId() {
        return this.mode == Mode.UNIDIRECTIONAL ? 2 : 0;
    }

    boolean permittedBy(Map<Integer, Long> limits) {
        if (limits == null) {
            return false;
        }

        if (this.mode == Mode.DATAGRAM) {
            long frameSize = this.payload.length == 0 ? 1 : 1L + QuicVarInt.encodedLength(this.payload.length) + this.payload.length;
            return frameSize <= limits.get(PARAM_MAX_DATAGRAM_FRAME_SIZE);
        }

        boolean bidi = this.mode == Mode.BIDIRECTIONAL;
        return limits.get(bidi ? PARAM_INITIAL_MAX_STREAMS_BIDI : PARAM_INITIAL_MAX_STREAMS_UNI) > 0 && limits.get(bidi ? PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE : PARAM_INITIAL_MAX_STREAM_DATA_UNI) >= this.payload.length && limits.get(PARAM_INITIAL_MAX_DATA) >= this.payload.length;
    }
}
