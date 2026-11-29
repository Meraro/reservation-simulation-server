package com.example.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.client.RestClientException;

@ActiveProfiles("test")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ReservationBenchmark {
    @Autowired TestRestTemplate http;
    @Autowired JdbcClient jdbc;
    @Autowired ObjectMapper json;
    @Value("${reservation.strategy}") String strategy;
    @Value("${bench.requests:400}") int requests;
    @Value("${bench.workers:16}") int workers;
    @Value("${bench.stock:200}") int stock;
    @Value("${bench.products:1}") int products;

    record Sample(int status, long nanos) {}
    record StockCheck(long id, int initialStock, int remainingStock, int bookings, int users) {}

    @Test
    void measureHttpBookings() throws Exception {
        if (workers < 1 || workers > requests || products < 1 || products > requests || stock < 0) {
            throw new IllegalArgumentException("Invalid benchmark parameters");
        }
        long warmupProduct = createProduct(32);
        var warmup = ConcurrentRequests.run(64, Math.min(workers, 64), i -> book(warmupProduct, i + 1));
        assertThat(warmup.results()).extracting(Sample::status).containsOnly(201, 409);

        long[] ids = new long[products];
        for (int i = 0; i < products; i++) {
            ids[i] = createProduct(stock);
        }
        var batch = ConcurrentRequests.run(requests, workers, i -> book(ids[i % products], i + 1));
        var samples = batch.results();
        long[] nanos = samples.stream().mapToLong(Sample::nanos).sorted().toArray();
        int[] successes = new int[products];
        int conflicts = 0;
        for (int i = 0; i < requests; i++) {
            int status = samples.get(i).status();
            if (status == 201) successes[i % products]++;
            if (status == 409) conflicts++;
        }
        int created = Arrays.stream(successes).sum();
        int unexpected = requests - created - conflicts;
        boolean consistent = true;
        List<StockCheck> checks = new ArrayList<>();
        for (int p = 0; p < products; p++) {
            StockCheck db = jdbc.sql("""
                    SELECT p.id, p.initial_stock, p.remaining_stock, COUNT(r.user_id) AS bookings,
                           COUNT(DISTINCT r.user_id) AS users
                    FROM products p LEFT JOIN reservations r ON r.product_id = p.id
                    WHERE p.id = ? GROUP BY p.id
                    """).param(ids[p]).query(StockCheck.class).single();
            int attempts = requests / products + (p < requests % products ? 1 : 0);
            consistent &= db.initialStock() == stock && db.remainingStock() >= 0
                    && db.remainingStock() + db.bookings() == stock && db.users() == db.bookings()
                    && db.bookings() == successes[p] && db.bookings() == Math.min(stock, attempts);
            checks.add(db);
        }

        var result = Map.of(
                "timestamp", Instant.now().toString(), "strategy", strategy,
                "workload", Map.of("requests", requests, "workers", workers, "products", products,
                        "stockPerProduct", stock, "warmupRequests", 64),
                "environment", Map.of("postgres", jdbc.sql("SHOW server_version").query(String.class).single(),
                        "java", System.getProperty("java.version"), "os", System.getProperty("os.name")),
                "requestsPerSecond", requests * 1e9 / batch.elapsedNanos(),
                "latencyMs", Map.of("mean", Arrays.stream(nanos).average().orElseThrow() / 1e6,
                        "p95", percentileMs(nanos, 95), "p99", percentileMs(nanos, 99)),
                "responses", Map.of("success", created, "failed", requests - created,
                        "conflict", conflicts, "unexpected", unexpected),
                "consistent", consistent, "database", checks);
        Path directory = Path.of(System.getProperty("bench.output", "target/benchmarks"));
        Files.createDirectories(directory);
        Path file = Files.createTempFile(directory, strategy + "-", ".json");
        json.writerWithDefaultPrettyPrinter().writeValue(file.toFile(), result);
        System.out.println("Benchmark result " + file.toAbsolutePath());
        assertThat(unexpected).isZero();
        assertThat(consistent).isTrue();
    }

    private long createProduct(int initialStock) {
        return http.postForObject("/products", Map.of("name", "benchmark", "stock", initialStock), Product.class).id();
    }

    private Sample book(long id, int userId) {
        long begin = System.nanoTime();
        int status;
        try {
            status = http.postForEntity("/products/{id}/reservations", Map.of("userId", userId), String.class, id)
                    .getStatusCode().value();
        } catch (RestClientException connectionError) {
            status = 0;
        }
        return new Sample(status, System.nanoTime() - begin);
    }

    private static double percentileMs(long[] sortedNanos, int percentile) {
        int rank = (int) Math.ceil(sortedNanos.length * (percentile / 100.0));
        return sortedNanos[rank - 1] / 1e6;
    }
}
