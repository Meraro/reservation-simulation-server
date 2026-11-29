package com.example.reservation;

import static com.example.reservation.BatchReservationTransaction.Operation.CANCEL;
import static com.example.reservation.BatchReservationTransaction.Operation.RESERVE;
import static com.example.reservation.BatchReservationTransaction.Outcome.CANCELLED;
import static com.example.reservation.BatchReservationTransaction.Outcome.RESERVED;
import static com.example.reservation.BatchReservationTransaction.Outcome.SOLD_OUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.reservation.BatchReservationTransaction.Command;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;

@ActiveProfiles({"test", "experiment"})
@TestPropertySource(properties = {"reservation.batch.enabled=true", "experiment.slow-ms=100000"})
class BatchReservationTest extends ReservationIntegrationTest {
    private static final Path TELEMETRY_DIRECTORY = Path.of("target", "batch-test-telemetry", UUID.randomUUID().toString());
    @Autowired BatchReservationTransaction transaction;
    @Autowired ObjectMapper json;

    @DynamicPropertySource
    static void telemetryDirectory(DynamicPropertyRegistry properties) {
        properties.add("experiment.directory", TELEMETRY_DIRECTORY::toString);
    }

    @Test
    void requestOrderControlsAllocationAndZeroDeltaSkipsStockUpdate() {
        long productId = service.createProduct("Batch", 1).id();
        service.reserve(productId, 1);
        String originalStockVersion = stockVersion(productId);

        var result = transaction.execute(productId, List.of(
                new Command(RESERVE, 2), new Command(CANCEL, 1), new Command(RESERVE, 3)));

        assertThat(result.outcomes()).containsExactly(SOLD_OUT, CANCELLED, RESERVED);
        assertThat(result.stockUpdated()).isFalse();
        assertThat(stockVersion(productId)).isEqualTo(originalStockVersion);
        assertThat(service.getProduct(productId).remainingStock()).isZero();
        assertThat(reservedUsers(productId)).containsExactly(3L);
    }

    @Test
    void failureRollsBackEarlierMutationsInTheSameBatch() {
        long productId = service.createProduct("Rollback", 2).id();

        assertThatThrownBy(() -> transaction.execute(productId, List.of(
                new Command(RESERVE, 1), new Command(RESERVE, 0))))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(service.getProduct(productId).remainingStock()).isEqualTo(2);
        assertThat(reservedUsers(productId)).isEmpty();
    }

    @Test
    void experimentLogsAsyncResponseAndCommittedBatch() throws Exception {
        long productId = service.createProduct("Telemetry", 1).id();
        var headers = new HttpHeaders();
        String run = UUID.randomUUID().toString();
        headers.set("X-Run-Id", run);
        headers.set("X-Request-Id", "1");
        var response = http.postForEntity("/products/{id}/reservations",
                new HttpEntity<>(Map.of("userId", 1), headers), String.class, productId);
        assertThat(response.getStatusCode().value()).isEqualTo(201);
        assertThat(reservedUsers(productId)).containsExactly(1L);
        var probeHeaders = new HttpHeaders();
        probeHeaders.set("X-Run-Id", run + "-read");
        probeHeaders.set("X-Request-Id", "probe");
        var readResponse = http.exchange("/products/{id}", org.springframework.http.HttpMethod.GET,
                new HttpEntity<>(probeHeaders), String.class, productId);
        assertThat(readResponse.getHeaders().getFirst("X-Request-Metrics")).isEqualTo("server-v1");

        Path log;
        try (var files = Files.list(TELEMETRY_DIRECTORY)) {
            log = files.findFirst().orElseThrow();
        }
        int received = 0;
        int completed = 0;
        var requests = new ArrayList<JsonNode>();
        var batches = new ArrayList<JsonNode>();
        var reads = new ArrayList<JsonNode>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (System.nanoTime() < deadline && (completed == 0 || batches.isEmpty())) {
            received = 0;
            completed = 0;
            requests.clear();
            batches.clear();
            reads.clear();
            for (String line : Files.readString(log).lines().toList()) {
                if (!line.endsWith("}")) continue;
                var row = json.readTree(line);
                var count = row.path("counts").path(run);
                received += count.path(0).asInt();
                completed += count.path(1).asInt();
                if ("request".equals(row.path("type").asText()) && run.equals(row.path("run").asText())) {
                    requests.add(row);
                }
                if ("request".equals(row.path("type").asText()) && (run + "-read").equals(row.path("run").asText())) {
                    reads.add(row);
                }
                if ("sample".equals(row.path("type").asText())) {
                    assertThat(row.has("cpuPct") || row.has("gcMs") || row.has("active") || row.has("waiting")).isFalse();
                }
                if ("batch".equals(row.path("type").asText()) && productId == row.path("productId").asLong()) {
                    batches.add(row);
                }
            }
            if (completed == 0 || batches.isEmpty()) Thread.sleep(100);
        }
        assertThat(received).isEqualTo(1);
        assertThat(completed).isEqualTo(1);
        assertThat(reads).singleElement().satisfies(row -> {
            assertThat(row.path("method").asText()).isEqualTo("GET");
            assertThat(row.path("status").asInt()).isEqualTo(200);
            assertThat(row.path("ms").asDouble()).isPositive();
        });
        assertThat(requests).singleElement().satisfies(row -> {
            assertThat(row.path("status").asInt()).isEqualTo(201);
            assertThat(row.path("startTs").asLong()).isPositive();
            assertThat(row.path("ts").asLong()).isGreaterThanOrEqualTo(row.path("startTs").asLong());
            assertThat(row.path("ms").asDouble()).isPositive();
        });
        assertThat(batches).singleElement().satisfies(row -> {
            assertThat(row.path("commits").asInt()).isEqualTo(1);
            assertThat(row.path("stockUpdates").asInt()).isEqualTo(1);
            assertThat(row.path("queueWaitMs").size()).isEqualTo(1);
        });
    }

    private String stockVersion(long productId) {
        return jdbc.sql("SELECT xmin::text FROM products WHERE id = ?").param(productId).query(String.class).single();
    }

    private List<Long> reservedUsers(long productId) {
        return jdbc.sql("SELECT user_id FROM reservations WHERE product_id = ?")
                .param(productId).query(Long.class).list();
    }
}
