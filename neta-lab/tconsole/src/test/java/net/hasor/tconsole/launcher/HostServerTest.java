/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.launcher;
import java.io.*;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.tconsole.launcher.hosts.HostTelService;
import net.hasor.test.tconsole.TestExecutor;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HostServerTest {
    @Test
    public void pip_host_test_1() throws Exception {
        try (HostTelService telService = new HostTelService(); PipedWriter dataIn = new PipedWriter(); PipedReader input = new PipedReader(dataIn)) {
            telService.addCommand("test", new TestExecutor());
            StringWriter dataOut = new StringWriter();
            Future<HostTelService> finished = telService.startAt(true, input, dataOut);

            dataIn.write("help\ntest\nexit\n");
            dataIn.flush();
            finished.get(5, TimeUnit.SECONDS);

            String output = dataOut.toString();
            assertTrue(output.contains("use the 'exit' or 'quit' out of the console."), output);
            assertTrue(output.contains(" - test  hello help."), output);
            assertTrue(output.contains("{\"args\":\"\",\"name\":\"test\",\"body\":\"\"}"), output);
            assertTrue(output.contains("bye."), output);
            assertFalse(telService.isSilent());
        }
    }

    public static void main(String[] args) {
        HostTelService telService = new HostTelService();
        telService.addCommand("test", new TestExecutor());

        telService.startAt(false, new InputStreamReader(System.in), new PrintWriter(System.out));
    }
}
