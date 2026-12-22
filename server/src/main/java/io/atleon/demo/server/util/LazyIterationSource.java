package io.atleon.demo.server.util;

import io.spring.streamsource.AbstractSource;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.util.Iterator;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * A source that creates its {@link Iterator} on the first call to {@link #receiveNext()}
 * and reads one non-null item at a time.
 *
 * @param <T> item type
 */
public abstract class LazyIterationSource<T> extends AbstractSource<T> {

    private @Nullable Iterator<? extends T> iterator;

    private LazyIterationSource() {}

    /**
     * Creates a source that obtains a {@link Stream} on the receiving thread at the first
     * read. Closing the source before the first read skips the supplier entirely.
     *
     * <p>The source closes the stream when iteration ends, a read fails, or the caller
     * invokes {@link #close()}.
     *
     * @param <T>      item type
     * @param supplier supplies a stream of non-null items
     * @return a source that lazily reads a supplied stream
     */
    public static <T> LazyIterationSource<T> ofStream(Supplier<? extends Stream<? extends T>> supplier) {
        return new OfStream<>(supplier);
    }

    @Override
    protected final @Nullable T receiveItem() throws IOException, InterruptedException {
        if (iterator == null) {
            iterator = Objects.requireNonNull(createIterator(), "iterator");
        }
        return iterator.hasNext() ? Objects.requireNonNull(iterator.next(), "next") : null;
    }

    protected abstract Iterator<? extends T> createIterator() throws IOException, InterruptedException;

    @FunctionalInterface
    public interface Supplier<T> {

        T get() throws IOException, InterruptedException;
    }

    private static final class OfStream<T> extends LazyIterationSource<T> {

        private final Supplier<? extends Stream<? extends T>> supplier;

        private @Nullable Stream<? extends T> stream;

        private OfStream(Supplier<? extends Stream<? extends T>> supplier) {
            this.supplier = supplier;
        }

        @Override
        protected Iterator<? extends T> createIterator() throws IOException, InterruptedException {
            if (stream == null) {
                stream = Objects.requireNonNull(supplier.get(), "stream");
            }
            return stream.iterator();
        }

        @Override
        protected void handleClose(@Nullable Throwable failure) throws IOException {
            if (stream != null) {
                stream.close();
            }
        }
    }
}
