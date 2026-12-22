package io.atleon.demo.server.util;

import io.spring.streamsource.Source;
import io.spring.streamsource.flow.FlowSourceAdapter;
import org.reactivestreams.Publisher;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;

import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.Function;

/**
 * Adapts blocking {@link Source} instances to and from Reactor publishers via JDK {@link Flow}.
 */
public final class ReactorAdapter {

    private ReactorAdapter() {}

    /**
     * Maps each input to a {@link Flux} that creates a fresh {@link Source} per subscription. The
     * scheduler runs the receive loop as downstream demand allows.
     *
     * <p>The receive loop closes the source on completion, failure, or cancellation. Cancellation
     * can interrupt a blocked receive.
     *
     * @param <T>       input type
     * @param <V>       output type
     * @param process   creates a source for the input without blocking
     * @param scheduler caller-managed scheduler for blocking reads
     * @return a mapper that publishes the items read from each source
     */
    public static <T, V> Function<T, Flux<V>> publishing(Function<? super T, Source<V>> process, Scheduler scheduler) {
        return t -> Flux.defer(() -> toFlux(process.apply(t), scheduler));
    }

    /**
     * Returns a blocking {@link Source} that subscribes on the first read.
     */
    public static <T> Source<T> toSource(Publisher<T> publisher) {
        return FlowSourceAdapter.toSource(JdkFlowAdapter.publisherToFlowPublisher(publisher));
    }

    /**
     * Returns a single-subscriber {@link Flux} that reads the source on the scheduler.
     */
    public static <T> Flux<T> toFlux(Source<T> source, Scheduler scheduler) {
        return toFlux(source, scheduler::schedule);
    }

    /**
     * Returns a single-subscriber {@link Flux} that reads the source on the executor.
     */
    public static <T> Flux<T> toFlux(Source<T> source, Executor executor) {
        return toFlux(FlowSourceAdapter.toPublisher(source, executor));
    }

    /**
     * Adapts a JDK {@link Flow.Publisher} to a Reactor {@link Flux}.
     */
    public static <T> Flux<T> toFlux(Flow.Publisher<T> flowPublisher) {
        return JdkFlowAdapter.flowPublisherToFlux(flowPublisher);
    }
}
