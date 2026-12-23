/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.Closeable;
import java.io.IOException;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.LinkedHashSet;
import java.util.Set;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.unix.NativeUnix;

/** One socket owns its bound file and may serve several independent datagram peers. */
final class UnixSocket implements Closeable {
    private final NativeUnix.Socket       socket;
    private final SoContextService        context;
    private final SelectableChannel       channel;
    private       UnixDomainSocketAddress local;
    private       Object                  fileKey;
    private       Path                    temporary;
    private       Runnable                reader;
    private       Set<Runnable>           writers;
    private       boolean                 closed;

    UnixSocket(SoContextService context, UnixSocketType type) throws IOException {
        this(context, NativeLibraryResources.unix().open(type.code), UnixDomainSocketAddress.of(""));
    }

    UnixSocket(SoContextService context, NativeUnix.Socket socket, UnixDomainSocketAddress local) throws IOException {
        this.context = context;
        this.socket = socket;
        try {
            this.channel = socket.selectableChannel();
            this.local = local;
        } catch (Throwable failure) {
            socket.close();
            throw failure;
        }
    }

    UnixDomainSocketAddress local() {
        return this.local;
    }

    private NativeUnix.Socket handle() throws ClosedChannelException {
        if (this.closed) {
            throw new ClosedChannelException();
        }
        return this.socket;
    }

    synchronized void bind(UnixDomainSocketAddress address) throws IOException {
        if (address == null) {
            this.temporary = Files.createTempDirectory("neta-");
            address = UnixDomainSocketAddress.of(this.temporary.resolve("peer"));
        }
        this.handle().bind(address);
        this.local = address;
        this.fileKey = this.attributes().fileKey();
    }

    synchronized void listen(int backlog) throws IOException {
        this.handle().listen(backlog);
    }

    synchronized NativeUnix.Socket accept(byte[] peer, Runnable resume) throws IOException {
        NativeUnix.Socket accepted = this.handle().accept(peer);
        if (accepted == null) {
            this.watchRead(resume);
        }
        return accepted;
    }

    synchronized int connect(byte[] peer, Runnable resume) throws IOException {
        int result = this.handle().connect(peer);
        if (result != 0 && result != NativeUnix.AGAIN) {
            this.watchWrite(resume);
        }
        return result;
    }

    synchronized int read(byte[] bytes, byte[] peer, Runnable resume) throws IOException {
        int count = this.handle().read(bytes, bytes.length, peer);
        if (count == NativeUnix.AGAIN) {
            this.watchRead(resume);
        }
        return count;
    }

    synchronized int write(ByteBuffer bytes, byte[] peer, Runnable resume) throws IOException {
        int count = this.handle().write(bytes.array(), bytes.position(), bytes.remaining(), peer);
        if (count == NativeUnix.AGAIN) {
            this.watchWrite(resume);
        }
        return count;
    }

    synchronized void shutdownInput() throws IOException {
        this.handle().shutdownInput();
    }

    synchronized void shutdownOutput() throws IOException {
        this.handle().shutdownOutput();
    }

    private void watchRead(Runnable resume) throws IOException {
        if (this.reader == null) {
            this.context.watchIo(this.channel, this.interests() | SelectionKey.OP_READ, this::ready);
        }
        this.reader = resume;
    }

    private void watchWrite(Runnable resume) throws IOException {
        if (this.writers == null) {
            this.context.watchIo(this.channel, this.interests() | SelectionKey.OP_WRITE, this::ready);
            this.writers = new LinkedHashSet<>();
        }
        this.writers.add(resume);
    }

    synchronized void removeWriter(Runnable resume) {
        if (this.writers != null) {
            this.writers.remove(resume);
        }
    }

    private int interests() {
        return (this.reader == null ? 0 : SelectionKey.OP_READ) | (this.writers == null ? 0 : SelectionKey.OP_WRITE);
    }

    private void ready(SelectionKey key) {
        Runnable read;
        Set<Runnable> write;
        synchronized (this) {
            if (this.closed) {
                return;
            }
            read = key.isReadable() ? this.reader : null;
            write = key.isWritable() ? this.writers : null;
            if (read != null) {
                this.reader = null;
            }
            if (write != null) {
                this.writers = null;
            }
            key.interestOps(this.interests());
        }
        if (read != null) {
            read.run();
        }
        if (write != null) {
            write.forEach(Runnable::run);
        }
    }

    private BasicFileAttributes attributes() throws IOException {
        return Files.readAttributes(this.local.getPath(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    }

    @Override
    public void close() throws IOException {
        synchronized (this) {
            if (this.closed) {
                return;
            }
            this.closed = true;
            this.reader = null;
            this.writers = null;
        }
        this.socket.close();
        this.context.wakeupIo();
        try {
            if (this.fileKey != null && this.fileKey.equals(this.attributes().fileKey())) {
                Files.deleteIfExists(this.local.getPath());
            }
        } catch (NoSuchFileException ignored) {
            // The owner may already have unlinked a live socket.
        } finally {
            if (this.temporary != null) {
                Files.deleteIfExists(this.temporary);
            }
        }
    }
}
