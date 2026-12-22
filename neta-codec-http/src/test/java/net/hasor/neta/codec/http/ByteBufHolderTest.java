package net.hasor.neta.codec.http;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufHolder;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

public class ByteBufHolderTest {
    @Test
    public void contentIsBorrowedUntilRelease() {
        verifyRelease(new DefaultHttpContent(ByteBuf.wrap(new byte[2])));
        verifyRelease(new DefaultHttpByteBuf(ByteBuf.wrap(new byte[2])));
        verifyRelease(BinaryWebSocketMessage.request(ByteBuf.wrap(new byte[2])));
        verifyRelease(new PingWebSocketEvent(ByteBuf.wrap(new byte[2])));
        verifyRelease(new PongWebSocketEvent(ByteBuf.wrap(new byte[2])));
        verifyRelease(WebSocketFrame.create(WebSocketOpcode.BINARY, true, false, null, ByteBuf.wrap(new byte[2])));
    }

    private void verifyRelease(ByteBufHolder message) {
        ByteBuf content = message.content();
        assertSame(content, message.content());
        assertEquals(1, content.refCnt());
        message.release();
        assertEquals(0, content.refCnt());
    }
}
