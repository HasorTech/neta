/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transport.process;
/** 独立的 Java 子进程。读到 stdin 结束后退出。 */
public class EchoProcess {
    public static void main(String[] args) throws Exception {
        System.out.print("echo:");
        System.in.transferTo(System.out);
        System.out.flush();
        System.err.println("done");
    }
}
