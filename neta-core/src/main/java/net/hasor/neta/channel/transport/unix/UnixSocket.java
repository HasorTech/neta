/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.Closeable;
import java.io.IOException;
import java.net.UnixDomainSocketAddress;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.NativeDescriptor;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.unix.NativeUnix;

/** One owner of the descriptor and, only on successful bind, its socket file. */
final class UnixSocket implements Closeable {
    final         NativeDescriptor<NativeUnix.Socket> descriptor;
    private       UnixDomainSocketAddress             local;
    private       Object                              fileKey;
    private       Path                                temporary;

    UnixSocket(SoContextService context, UnixSocketType type) throws IOException {
        this(context, NativeLibraryResources.unix().open(type.code), UnixDomainSocketAddress.of(""));
    }

    UnixSocket(SoContextService context, NativeUnix.Socket socket, UnixDomainSocketAddress local) throws IOException {
        try {
            this.descriptor = new NativeDescriptor<>(context, socket, socket.descriptor(), socket::read, socket::write);
            this.local = local;
        } catch (Throwable failure) {
            socket.close();
            throw failure;
        }
    }

    UnixDomainSocketAddress local() {
        return this.local;
    }

    void bind(UnixDomainSocketAddress address) throws IOException {
        if (address == null) {
            this.temporary = Files.createTempDirectory("neta-");
            address = UnixDomainSocketAddress.of(this.temporary.resolve("peer"));
        }
        synchronized (this.descriptor) {
            this.descriptor.handle().bind(address);
            this.local = address;
            this.fileKey = this.attributes().fileKey();
        }
    }

    private BasicFileAttributes attributes() throws IOException {
        return Files.readAttributes(this.local.getPath(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeQuietly(this.descriptor);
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
