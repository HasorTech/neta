/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.client;
import java.io.IOException;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.tconsole.launcher.telnet.SocketTelService;
import org.junit.jupiter.api.Test;
import static net.hasor.tconsole.TelOptions.ENDCODE_OF_SILENT;
import static net.hasor.tconsole.TelOptions.SILENT;

public class ClientTest {

    @Test
    public void attribute_test_1() throws IOException {
        try (SocketTelService server = new SocketTelService(); TelClient client = new TelClient()) {
            server.start(new InetSocketAddress("127.0.0.1", 0), s -> true);

            client.setAttribute("abc", "cba");
            client.connectTo(server.getListenAddress());

            assert StringUtils.equals("cba", client.sendCommand("get abc"));
        }
    }

    @Test
    public void attribute_test_2() throws IOException {
        try (TelClient client = new TelClient()) {
            try {
                client.setAttribute(SILENT, "cba");
                assert false;
            } catch (Exception e) {
                assert StringUtils.equals("the client does not support set SILENT attribute.", e.getMessage());
            }

            try {
                client.setAttribute(ENDCODE_OF_SILENT, "cba");
                assert false;
            } catch (Exception e) {
                assert StringUtils.equals("the client does not support set ENDCODE_OF_SILENT attribute.", e.getMessage());
            }

            client.setAttribute("abc", "cba");

            try {
                client.sendCommand("abc");
                assert false;
            } catch (Exception e) {
                assert StringUtils.equals("the TelClient has been closed or not init.", e.getMessage());
            }
        }
    }
}
