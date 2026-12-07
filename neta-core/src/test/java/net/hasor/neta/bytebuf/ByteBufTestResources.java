package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/** Owns only buffers explicitly created for a synchronous buffer test. */
public final class ByteBufTestResources implements BeforeEachCallback, AfterEachCallback {
    private final List<ByteBuf>          owned = new ArrayList<>();
    private       ByteBufAllocatorMetric metric;
    private       long                   allocations;
    private       long                   bytes;
    private       boolean                baselineCaptured;

    static PageChunkPool addHeapChunk(BufferPool pool) {
        PageChunkPool chunk = pool.newAllocator(ByteBuffer::allocate);
        pool.qInit.lockOffer(chunk);
        return chunk;
    }

    public <T extends ByteBuf> T own(T buffer) {
        this.owned.add(buffer);
        return buffer;
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        this.baselineCaptured = false;
        this.metric = ByteBufAllocator.DEFAULT.metric();
        this.allocations = this.metric.totalActiveAllocations();
        this.bytes = this.metric.totalActiveBytes();
        this.baselineCaptured = true;
    }

    @Override
    public void afterEach(ExtensionContext context) {
        List<Throwable> failures = new ArrayList<>();
        for (int i = this.owned.size() - 1; i >= 0; i--) {
            ByteBuf buffer = this.owned.get(i);
            try {
                // Another owner may still hold an extra reference after this fixture releases its own.
                Assertions.assertEquals(1, buffer.refCnt(), "fixture must own exactly one reference");
            } catch (Throwable failure) {
                failures.add(failure);
            } finally {
                try {
                    if (buffer.refCnt() > 0) {
                        buffer.release();
                    }
                } catch (Throwable failure) {
                    failures.add(failure);
                }
            }
        }
        this.owned.clear();

        if (this.baselineCaptured) {
            try {
                Assertions.assertEquals(this.allocations, this.metric.totalActiveAllocations(), "fixture retained allocations");
                Assertions.assertEquals(this.bytes, this.metric.totalActiveBytes(), "fixture retained bytes");
            } catch (Throwable failure) {
                failures.add(failure);
            }
        }

        this.baselineCaptured = false;
        this.metric = null;
        Assertions.assertAll(failures.stream().map(failure -> () -> {
            throw failure;
        }));
    }
}
