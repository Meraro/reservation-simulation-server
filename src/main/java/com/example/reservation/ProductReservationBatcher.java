package com.example.reservation;

import com.example.reservation.BatchReservationTransaction.Command;
import com.example.reservation.BatchReservationTransaction.Outcome;
import jakarta.annotation.PreDestroy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
@ConditionalOnProperty(name = "reservation.batch.enabled", havingValue = "true")
class ProductReservationBatcher {
    enum Scope { GLOBAL, FIXED, PRODUCT }

    private final BatchReservationTransaction transaction;
    private final ObjectProvider<ExperimentTelemetry> telemetry;
    private final ExecutorService workers;
    private final List<FixedWorker> fixedWorkers;
    private final int maxBatchSize;
    private final int maxPending;
    private final Scope scope;
    private final int workerCount;
    private final Map<Long, ArrayDeque<Pending>> queues = new HashMap<>();
    private int pendingCount;
    private volatile boolean closed;

    private record Pending(long productId, Command command, long acceptedAt, CompletableFuture<Outcome> response) {}
    private record FixedWorker(Thread thread, Semaphore ready) {}

    ProductReservationBatcher(BatchReservationTransaction transaction, ObjectProvider<ExperimentTelemetry> telemetry,
            @Value("${reservation.batch.max-size}") int maxBatchSize,
            @Value("${reservation.batch.max-pending:1024}") int maxPending,
            @Value("${reservation.batch.workers:4}") int workerCount,
            @Value("${reservation.batch.scope:PRODUCT}") Scope scope) {
        if (maxBatchSize < 1 || maxPending < maxBatchSize || workerCount < 1) {
            throw new IllegalArgumentException("Require 1 <= batch max-size <= max-pending and at least one worker");
        }
        this.transaction = transaction;
        this.telemetry = telemetry;
        this.maxBatchSize = maxBatchSize;
        this.maxPending = maxPending;
        this.scope = scope;
        this.workerCount = workerCount;
        if (scope == Scope.FIXED) {
            workers = null;
            fixedWorkers = new ArrayList<>(workerCount);
            for (int queueId = 0; queueId < workerCount; queueId++) {
                var ready = new Semaphore(0);
                int group = queueId;
                var thread = new Thread(() -> runFixedWorker(group, ready), "reservation-fixed-" + group);
                fixedWorkers.add(new FixedWorker(thread, ready));
            }
            fixedWorkers.forEach(worker -> worker.thread().start());
        } else {
            fixedWorkers = List.of();
            workers = Executors.newFixedThreadPool(scope == Scope.GLOBAL ? 1 : workerCount);
        }
    }

    synchronized CompletableFuture<Outcome> submit(long productId, Command command) {
        if (closed || pendingCount >= maxPending) {
            throw unavailable();
        }
        var response = new CompletableFuture<Outcome>();
        long queueId = switch (scope) {
            case GLOBAL -> 0;
            case FIXED -> Math.floorMod(productId, workerCount);
            case PRODUCT -> productId;
        };
        var queue = queues.get(queueId);
        boolean idle = queue == null;
        if (idle) {
            queue = new ArrayDeque<>();
            queues.put(queueId, queue);
        }
        queue.addLast(new Pending(productId, command, System.nanoTime(), response));
        pendingCount++;
        if (idle) {
            schedule(queueId);
        }
        return response;
    }

    private void schedule(long queueId) {
        if (scope == Scope.FIXED) {
            fixedWorkers.get((int) queueId).ready().release();
        } else {
            workers.execute(() -> drain(queueId));
        }
    }

    private void runFixedWorker(int queueId, Semaphore ready) {
        try {
            while (true) {
                ready.acquire();
                if (closed) {
                    return;
                }
                drain(queueId);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private synchronized List<Pending> takeBatch(long queueId) {
        var queue = queues.get(queueId);
        if (queue == null || queue.isEmpty()) {
            return List.of();
        }
        long productId = queue.getFirst().productId();
        List<Pending> batch = new ArrayList<>(Math.min(queue.size(), maxBatchSize));
        while (batch.size() < maxBatchSize && !queue.isEmpty() && queue.getFirst().productId() == productId) {
            batch.add(queue.removeFirst());
        }
        return batch;
    }

    private void drain(long queueId) {
        var batch = takeBatch(queueId);
        if (batch.isEmpty()) {
            return;
        }
        long started = System.nanoTime();
        long productId = batch.get(0).productId();
        try {
            var result = transaction.execute(productId, batch.stream().map(Pending::command).toList());
            double transactionMs = (System.nanoTime() - started) / 1e6;
            for (int i = 0; i < batch.size(); i++) {
                batch.get(i).response().complete(result.outcomes().get(i));
            }
            telemetry.ifAvailable(log -> log.recordBatch(productId, batch.size(), transactionMs,
                    batch.stream().map(request -> (started - request.acceptedAt()) / 1e6).toList(),
                    result.stockUpdated()));
        } catch (RuntimeException failure) {
            batch.forEach(request -> request.response().completeExceptionally(failure));
        } finally {
            finishBatch(queueId, batch.size());
        }
    }

    private synchronized void finishBatch(long queueId, int size) {
        pendingCount -= size;
        if (closed) {
            return;
        }
        if (queues.get(queueId).isEmpty()) {
            queues.remove(queueId);
        } else {
            schedule(queueId);
        }
    }

    @PreDestroy
    void close() {
        List<Pending> rejected = new ArrayList<>();
        synchronized (this) {
            closed = true;
            queues.values().forEach(rejected::addAll);
            queues.clear();
            pendingCount -= rejected.size();
            if (scope == Scope.FIXED) {
                fixedWorkers.forEach(worker -> worker.ready().release());
            } else {
                workers.shutdown();
            }
        }
        rejected.forEach(request -> request.response().completeExceptionally(unavailable()));
        try {
            if (scope == Scope.FIXED) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                for (var worker : fixedWorkers) {
                    TimeUnit.NANOSECONDS.timedJoin(worker.thread(), deadline - System.nanoTime());
                }
                fixedWorkers.stream().map(FixedWorker::thread).filter(Thread::isAlive).forEach(Thread::interrupt);
            } else if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
                workers.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            if (scope == Scope.FIXED) {
                fixedWorkers.forEach(worker -> worker.thread().interrupt());
            } else {
                workers.shutdownNow();
            }
            Thread.currentThread().interrupt();
        }
    }

    private static ResponseStatusException unavailable() {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Reservation queue unavailable");
    }
}
