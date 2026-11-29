package com.example.reservation;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

final class ConcurrentRequests {
    record Batch<T>(List<T> results, long elapsedNanos) {}

    static <T> Batch<T> run(int requests, int workers, IntFunction<T> action) throws Exception {
        var pool = Executors.newFixedThreadPool(workers);
        var ready = new CountDownLatch(workers);
        var start = new CountDownLatch(1);
        try {
            List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < requests; i++) {
                int index = i;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return action.apply(index);
                }));
            }
            if (!ready.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("Workers did not start");
            long begin = System.nanoTime();
            start.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> future : futures) {
                results.add(future.get(30, TimeUnit.SECONDS));
            }
            return new Batch<>(results, System.nanoTime() - begin);
        } finally {
            start.countDown();
            pool.shutdownNow();
        }
    }
}
