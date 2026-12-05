package io.atleon.demo.server.util;

import java.io.IOException;

/**
 * Functional handle to a method reference that throws idiomatic Stream Source exceptions. Usually
 * useful when wanting to pass a reference to {@link io.spring.streamsource.Sink#send(Object)},
 * without exposing access to completion methods.
 */
@FunctionalInterface
public interface ItemSender<T> {

    void send(T t) throws IOException, InterruptedException;
}
