package com.example.reservation;

import static com.example.reservation.BatchReservationTransaction.Operation.RESERVE;
import static com.example.reservation.BatchReservationTransaction.Outcome.RESERVED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.reservation.BatchReservationTransaction.Command;
import com.example.reservation.BatchReservationTransaction.Outcome;
import com.example.reservation.BatchReservationTransaction.Result;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.server.ResponseStatusException;

class GlobalReservationQueueTest {
    @Test
    void fixedQueueKeepsEachBucketOnItsOwnThread() throws Exception {
        var transaction = mock(BatchReservationTransaction.class);
        var telemetry = new org.springframework.beans.factory.support.DefaultListableBeanFactory()
                .getBeanProvider(ExperimentTelemetry.class);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        Map<Long, Thread> executionThreads = new ConcurrentHashMap<>();
        when(transaction.execute(anyLong(), anyList())).thenAnswer(invocation -> {
            long product = invocation.getArgument(0);
            executionThreads.put(product, Thread.currentThread());
            if (product == 1) {
                entered.countDown();
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Test did not release the first transaction");
                }
            }
            return new Result(List.of(RESERVED), true);
        });

        var queue = new ProductReservationBatcher(transaction, telemetry, 2, 8, 4,
                ProductReservationBatcher.Scope.FIXED);
        try {
            var first = queue.submit(1, new Command(RESERVE, 1));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var sameBucket = queue.submit(5, new Command(RESERVE, 2));
            var differentBucket = queue.submit(2, new Command(RESERVE, 3));
            assertThat(differentBucket.get(5, TimeUnit.SECONDS)).isEqualTo(RESERVED);
            assertThat(sameBucket).isNotDone();
            release.countDown();
            assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(RESERVED);
            assertThat(sameBucket.get(5, TimeUnit.SECONDS)).isEqualTo(RESERVED);
            assertThat(queue.submit(9, new Command(RESERVE, 4)).get(5, TimeUnit.SECONDS)).isEqualTo(RESERVED);
            assertThat(executionThreads.get(5L)).isSameAs(executionThreads.get(1L));
            assertThat(executionThreads.get(9L)).isSameAs(executionThreads.get(1L));
            assertThat(executionThreads.get(2L)).isNotSameAs(executionThreads.get(1L));
        } finally {
            release.countDown();
            queue.close();
        }
        assertThat(executionThreads.values()).noneMatch(Thread::isAlive);
    }

    @Test
    void drainsContiguousProductRunsWithoutReorderingAndRejectsAtCapacity() throws Exception {
        var transaction = mock(BatchReservationTransaction.class);
        ObjectProvider<ExperimentTelemetry> telemetry =
                new org.springframework.beans.factory.support.DefaultListableBeanFactory()
                        .getBeanProvider(ExperimentTelemetry.class);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        List<List<Long>> calls = Collections.synchronizedList(new ArrayList<>());
        when(transaction.execute(anyLong(), anyList())).thenAnswer(invocation -> {
            long product = invocation.getArgument(0);
            List<Command> commands = invocation.getArgument(1);
            calls.add(commands.stream().map(Command::userId).toList());
            if (product == 99) {
                entered.countDown();
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Test did not release the first transaction");
                }
            }
            return new Result(Collections.nCopies(commands.size(), RESERVED), true);
        });

        var queue = new ProductReservationBatcher(transaction, telemetry, 2, 6, 4,
                ProductReservationBatcher.Scope.GLOBAL);
        try {
            var first = queue.submit(99, new Command(RESERVE, 99));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            List<CompletableFuture<Outcome>> pending = List.of(
                    queue.submit(1, new Command(RESERVE, 1)),
                    queue.submit(1, new Command(RESERVE, 2)),
                    queue.submit(1, new Command(RESERVE, 3)),
                    queue.submit(2, new Command(RESERVE, 4)),
                    queue.submit(1, new Command(RESERVE, 5)));
            assertThat(pending).noneMatch(CompletableFuture::isDone);
            assertThatThrownBy(() -> queue.submit(2, new Command(RESERVE, 6)))
                    .isInstanceOfSatisfying(ResponseStatusException.class,
                            error -> assertThat(error.getStatusCode().value()).isEqualTo(503));
            release.countDown();
            assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(RESERVED);
            for (var response : pending) {
                assertThat(response.get(5, TimeUnit.SECONDS)).isEqualTo(RESERVED);
            }
            assertThat(calls).containsExactly(List.of(99L), List.of(1L, 2L), List.of(3L), List.of(4L), List.of(5L));
        } finally {
            release.countDown();
            queue.close();
        }
    }
}
