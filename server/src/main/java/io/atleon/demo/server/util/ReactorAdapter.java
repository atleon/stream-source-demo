package io.atleon.demo.server.util;

import io.spring.streamsource.Source;
import io.spring.streamsource.flow.FlowSourceAdapter;
import org.reactivestreams.Publisher;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;

import java.util.concurrent.Flow;

/**
 * Convenience methods that map Stream Source and JDK Flow types through Reactor's
 * {@link JdkFlowAdapter}.
 */
public final class ReactorAdapter {

    private ReactorAdapter() {}

    public static <T> Source<T> toSource(Publisher<T> publisher) {
        return FlowSourceAdapter.toSource(JdkFlowAdapter.publisherToFlowPublisher(publisher));
    }

    public static <T> Flux<T> toFlux(Flow.Publisher<T> flowPublisher) {
        return JdkFlowAdapter.flowPublisherToFlux(flowPublisher);
    }
}
