package io.atleon.demo.server.util;

import io.atleon.core.Alo;
import io.atleon.core.ComposedAlo;
import io.atleon.core.DefaultAloSenderResultSubscriber;
import io.atleon.core.SenderResult;
import io.atleon.util.Throwing;
import io.spring.streamsource.BlockingQueueExchange;
import io.spring.streamsource.Exchange;
import io.spring.streamsource.Sink;
import io.spring.streamsource.SinkCompleteException;
import io.spring.streamsource.Source;
import io.spring.streamsource.flow.FlowSourceAdapter;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Adapts reactive {@link Alo} senders to bounded Stream Source {@link Sink sinks}. Use
 * {@link #sendItemized} to wait for each acknowledgement or {@link #send} to forward
 * existing acknowledgement callbacks.
 */
public final class AloSinks {

    private AloSinks() {}

    /**
     * Creates a bounded sink and subscribes to the sender's results. Each call to
     * {@link Sink#send(Object)} waits for acknowledgement of that item. A successful return
     * confirms delivery according to the sender's guarantees.
     *
     * <p>After enqueueing, interruption or failure can leave delivery uncertain. Interrupting
     * the wait does not retract the item, and retrying may produce duplicates. This adapter
     * therefore cannot guarantee that a thrown exception means the item was not sent.
     *
     * @param <T>      item type
     * @param <R>      send result type
     * @param capacity maximum number of queued items, must be positive
     * @param sender   transforms items into send results, preserving their acknowledgement callbacks
     * @return a sink that waits for acknowledgement through a shared reactive sending pipeline
     */
    public static <T, R extends SenderResult> Sink<T> sendItemized(
            int capacity, Function<? super Publisher<Alo<T>>, ? extends Publisher<Alo<R>>> sender) {
        return new ItemizedSenderSink<>(capacity, sender, FlowSourceAdapter::toPublisher);
    }

    /**
     * Creates a bounded sink for existing {@link Alo} items and subscribes to the sender's
     * results. Each {@link Sink#send(Object) send} blocks until queue space is available,
     * then returns after enqueueing without waiting for acknowledgement.
     *
     * <p>Send results acknowledge or negatively acknowledge the original items through their
     * preserved callbacks. Completing the sink does not wait for queued or in-flight sends,
     * and pipeline termination can leave items unacknowledged.
     *
     * <p>If the sending pipeline fails, {@code errorHandler} receives the terminal error once,
     * even if no further items are sent. Normal completion does not invoke the handler.
     *
     * <p>The executor runs blocking queue consumption and must allow progress independently
     * of the sending thread. The caller is responsible for the executor's lifecycle.
     *
     * @param <T>          item type
     * @param <R>          send result type
     * @param capacity     maximum number of queued items, must be positive
     * @param sender       transforms items into send results, preserving their acknowledgement callbacks
     * @param executor     runs blocking queue consumption on a background thread
     * @param errorHandler handles terminal failures of the shared sending pipeline
     * @return a sink that forwards existing acknowledgement callbacks through a shared reactive sending pipeline
     */
    public static <T, R extends SenderResult> Sink<Alo<T>> send(
            int capacity,
            Function<? super Publisher<Alo<T>>, ? extends Publisher<Alo<R>>> sender,
            Executor executor,
            Consumer<? super Throwable> errorHandler) {
        var sink = new AloSenderSink<>(capacity, sender, (source) -> FlowSourceAdapter.toPublisher(source, executor));
        sink.onError(errorHandler);
        return sink;
    }

    @FunctionalInterface
    private interface SourcePublisher<T> {

        Flow.Publisher<T> publish(Source<T> source);
    }

    private static final class CompletedException extends Exception {}

    private abstract static class SenderSink<T, U, R extends SenderResult> implements Sink<T> {

        private final Exchange<Alo<U>> exchange;

        private final CompletableFuture<Void> termination = new CompletableFuture<>();

        public SenderSink(
                int capacity,
                Function<? super Publisher<Alo<U>>, ? extends Publisher<Alo<R>>> sender,
                SourcePublisher<Alo<U>> sourcePublisher) {
            this.exchange = new BlockingQueueExchange<>(capacity);
            ReactorAdapter.toFlux(sourcePublisher.publish(exchange))
                    .transform(sender)
                    .doOnComplete(() -> terminate(new CompletedException()))
                    .onErrorResume(error -> Mono.fromRunnable(() -> terminate(error)))
                    .subscribe(new DefaultAloSenderResultSubscriber<>());
        }

        @Override
        public final void send(T item) throws IOException, InterruptedException {
            if (!termination.isDone()) {
                send(item, exchange);
            } else if (termination.isCompletedExceptionally() && !termination.isCancelled()) {
                throw new SinkCompleteException("Sending pipeline has terminated", termination.exceptionNow());
            } else {
                throw new SinkCompleteException("Sending pipeline has completed");
            }
        }

        @Override
        public final void complete() {
            exchange.complete();
        }

        @Override
        public final void completeExceptionally(Throwable cause) {
            exchange.completeExceptionally(cause);
        }

        public final void onError(Consumer<? super Throwable> errorHandler) {
            termination.whenComplete((_, error) -> {
                if (error != null && !(error instanceof CompletedException)) {
                    errorHandler.accept(error);
                }
            });
        }

        protected abstract void send(T t, Sink<Alo<U>> aloSink) throws IOException, InterruptedException;

        protected final void awaitTerminableIO(CompletableFuture<?> future) throws IOException, InterruptedException {
            try {
                CompletableFuture.anyOf(future, termination).get();
            } catch (ExecutionException e) {
                throw Throwing.propagateIO(e.getCause());
            }
        }

        private void terminate(Throwable cause) {
            termination.completeExceptionally(cause);
            exchange.close();
        }
    }

    private static final class ItemizedSenderSink<T, R extends SenderResult> extends SenderSink<T, T, R> {

        public ItemizedSenderSink(
                int capacity,
                Function<? super Publisher<Alo<T>>, ? extends Publisher<Alo<R>>> sender,
                SourcePublisher<Alo<T>> sourcePublisher) {
            super(capacity, sender, sourcePublisher);
        }

        @Override
        protected void send(T t, Sink<Alo<T>> aloSink) throws IOException, InterruptedException {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            Alo<T> alo = new ComposedAlo<>(t, () -> sent.complete(null), sent::completeExceptionally);
            aloSink.send(alo);
            awaitTerminableIO(sent);
        }
    }

    private static final class AloSenderSink<T, R extends SenderResult> extends SenderSink<Alo<T>, T, R> {

        public AloSenderSink(
                int capacity,
                Function<? super Publisher<Alo<T>>, ? extends Publisher<Alo<R>>> sender,
                SourcePublisher<Alo<T>> sourcePublisher) {
            super(capacity, sender, sourcePublisher);
        }

        @Override
        protected void send(Alo<T> alo, Sink<Alo<T>> aloSink) throws IOException, InterruptedException {
            aloSink.send(alo);
        }
    }
}
