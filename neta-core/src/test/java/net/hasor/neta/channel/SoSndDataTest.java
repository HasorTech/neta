/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class SoSndDataTest {
    @RegisterExtension
    public final SoSndTestResources resources = new SoSndTestResources();

    @Test
    public void test_quic_message_failed_should_recycle() {
        ByteBuf failedBody = ByteBuf.wrap("failed".getBytes(StandardCharsets.UTF_8));
        QuicMessage failedMessage = QuicMessage.of(0, failedBody, false);

        SoSndData soData = new SoSndData(failedBody.readableBytes(), new Object[] { failedMessage }, new BasicFuture<NetChannel>(), null);
        soData.failed(new SoSndException("send failed"));

        assertTrue(failedBody.isFree());

        ByteBuf reusedBody = ByteBuf.wrap("reused".getBytes(StandardCharsets.UTF_8));
        QuicMessage reusedMessage = QuicMessage.of(2, reusedBody, true);
        assertSame(failedMessage, reusedMessage);

        reusedMessage.release();
        assertTrue(reusedBody.isFree());
    }

}
