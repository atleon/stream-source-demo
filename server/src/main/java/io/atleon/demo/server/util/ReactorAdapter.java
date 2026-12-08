package io.atleon.demo.server.util;

import io.spring.streamsource.BlockingQueueExchange;
import io.spring.streamsource.Sink;
import io.spring.streamsource.Source;
import io.spring.streamsource.flow.FlowSourceAdapter;
import org.reactivestreams.Publisher;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;

import java.util.concurrent.Flow;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Convenience methods that map Stream Source and JDK Flow types through Reactor's
 * {@link JdkFlowAdapter}.
 */
public final class ReactorAdapter {

    private ReactorAdapter() {}

    /**
     * Creates a mapper that invokes {@code process} on the scheduler for each subscription,
     * publishing its output through a bounded sink.
     *
     * <p>Semantics are similar to {@link Flux#handle(BiConsumer)}: {@code process} receives an
     * input and a sink for emitting results or signaling termination. This adapter allows zero
     * or more items per invocation, blocking sends when the sink's queue is full.
     *
     * <p>Explicitly completing the sink, normally or exceptionally, is good practice but not
     * required. If still open, the adapter completes it when {@code process} returns or
     * completes it exceptionally if {@code process} throws. All sink usage must occur
     * synchronously within the invocation; asynchronous usage of the provided sink is prohibited.
     *
     * @param <T>       input type
     * @param <V>       output type
     * @param capacity  maximum number of queued items, must be positive
     * @param scheduler runs processing and blocking queue consumption; must support concurrent tasks
     * @param process   synchronously processes an input using the provided sink
     * @return a mapper creating a Flux that processes the input anew for each subscription
     */
    public static <T, V> Function<T, Flux<V>> publishing(
            int capacity, Scheduler scheduler, BiConsumer<? super T, Sink<V>> process) {
        return t -> Flux.defer(() -> {
            var exchange = new BlockingQueueExchange<V>(capacity);

            var processing = scheduler.schedule(() -> {
                try {
                    process.accept(t, exchange);
                    exchange.complete();
                } catch (Throwable error) {
                    exchange.completeExceptionally(error);
                }
            });

            var flowPublisher = FlowSourceAdapter.toPublisher(exchange, scheduler::schedule);
            return toFlux(flowPublisher).doOnCancel(processing::dispose);
        });
    }

    /**
     * Adapts a reactive publisher to a blocking {@link Source}.
     */
    public static <T> Source<T> toSource(Publisher<T> publisher) {
        return FlowSourceAdapter.toSource(JdkFlowAdapter.publisherToFlowPublisher(publisher));
    }

    /**
     * Adapts a JDK {@link Flow.Publisher} to a Reactor {@link Flux}.
     */
    public static <T> Flux<T> toFlux(Flow.Publisher<T> flowPublisher) {
        return JdkFlowAdapter.flowPublisherToFlux(flowPublisher);
    }
}
