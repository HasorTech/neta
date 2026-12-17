/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.StringView;

/**
 * 对 ASCII 字段先看首字符，需要完整文本时再解析。观察源缓冲引用数的变化。
 *
 * <pre>{@code
 * [id=ABC] -> view(3, 3) -> charAt(0) -> A
 *                        -> resolve   -> ABC
 * }</pre>
 */
public class StringViewExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap("id=ABC".getBytes(StandardCharsets.US_ASCII))) {
            StringView view = StringView.request(buf, 3, 3);
            try {
                System.out.println("首字符=" + view.charAt(0) + "，已解析=" + view.isResolved() + "，引用数=" + buf.refCnt());

                // resolve 缓存完整字符串，同时归还对源缓冲的引用。
                System.out.println("文本=" + view.resolve() + "，已解析=" + view.isResolved() + "，引用数=" + buf.refCnt());
            } finally {
                view.release();
            }
        }
    }
}
