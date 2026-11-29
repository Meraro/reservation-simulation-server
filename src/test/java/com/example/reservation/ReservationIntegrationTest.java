package com.example.reservation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
abstract class ReservationIntegrationTest {
    @Autowired TestRestTemplate http;
    @Autowired JdbcClient jdbc;
    @Autowired ReservationService service;

    @Test
    void cancelledSeatCanBeReservedAgain() {
        Product product = createProduct(1);
        long id = product.id();
        assertThat(reserve(id, 7).getStatusCode().value()).isEqualTo(201);
        String path = "/products/{id}/reservations/7";
        assertThat(http.getForObject(path, Reservation.class, id)).isEqualTo(new Reservation(id, 7));
        assertThat(reserve(id, 7).getBody()).contains("Already reserved");
        assertThat(reserve(id, 8).getBody()).contains("Sold out");
        assertThat(cancel(id, 8)).isEqualTo(404);
        assertState(id, 1, 0);
        assertThat(cancel(id, 7)).isEqualTo(204);
        assertThat(http.getForEntity(path, String.class, id).getStatusCode().value()).isEqualTo(404);
        assertState(id, 0, 1);
        assertThat(reserve(id, 7).getStatusCode().value()).isEqualTo(201);
        assertState(id, 1, 0);
    }

    @Test
    void rejectsInvalidRequestsAndMissingProducts() {
        assertThat(http.postForEntity("/products", Map.of("name", " ", "stock", 1), String.class)
                .getStatusCode().value()).isEqualTo(400);
        assertThat(http.postForEntity("/products", Map.of("name", "A", "stock", -1), String.class)
                .getStatusCode().value()).isEqualTo(400);
        Product empty = createProduct(0);
        assertThat(reserve(empty.id(), 0).getStatusCode().value()).isEqualTo(400);
        assertThat(http.postForEntity("/products/{id}/reservations", Map.of("userId", 1.5),
                String.class, empty.id()).getStatusCode().value()).isEqualTo(400);
        assertThat(cancel(empty.id(), 0)).isEqualTo(400);
        assertThat(reserve(empty.id(), 1).getStatusCode().value()).isEqualTo(409);
        assertThat(http.getForEntity("/products/0", String.class).getStatusCode().value()).isEqualTo(400);
        assertThat(http.getForEntity("/products/{id}", String.class, Long.MAX_VALUE).getStatusCode().value()).isEqualTo(404);
        assertThat(reserve(Long.MAX_VALUE, 1).getStatusCode().value()).isEqualTo(404);
        assertThat(cancel(Long.MAX_VALUE, 1)).isEqualTo(404);
        assertState(empty.id(), 0, 0);
    }

    @Test
    void differentProductsAllocateTheirOwnStock() throws Exception {
        long first = createProduct(3).id();
        long second = createProduct(7).id();
        List<Integer> statuses = race(32, i -> reserve(i % 2 == 0 ? first : second, 1 + i / 2)
                .getStatusCode().value());
        assertThat(statuses).containsOnly(201, 409);
        assertThat(statuses).filteredOn(status -> status == 201).hasSize(10);
        assertState(first, 3, 0);
        assertState(second, 7, 0);
    }

    @Test
    void onlyAvailableSeatsAreAllocatedUnderContention() throws Exception {
        long id = createProduct(10).id();
        List<Integer> statuses = race(64, i -> reserve(id, i + 1).getStatusCode().value());
        assertThat(statuses).containsOnly(201, 409);
        assertThat(statuses).filteredOn(status -> status == 201).hasSize(10);
        assertState(id, 10, 0);
    }

    @Test
    void repeatedRequestsFromOneUserConsumeAndRestoreOnlyOneSeat() throws Exception {
        long id = createProduct(5).id();
        List<Integer> bookings = race(32, i -> reserve(id, 42).getStatusCode().value());
        assertThat(bookings).containsOnly(201, 409);
        assertThat(bookings).filteredOn(status -> status == 201).hasSize(1);
        assertState(id, 1, 4);

        List<Integer> cancellations = race(32, i -> cancel(id, 42));
        assertThat(cancellations).containsOnly(204, 404);
        assertThat(cancellations).filteredOn(status -> status == 204).hasSize(1);
        assertState(id, 0, 5);
    }

    @Test
    void bookingsAndCancellationsPreserveStockWhenInterleaved() throws Exception {
        long id = createProduct(8).id();
        for (int user = 1; user <= 8; user++) {
            assertThat(reserve(id, user).getStatusCode().value()).isEqualTo(201);
        }
        List<Integer> statuses = race(16, i -> i % 2 == 0
                ? cancel(id, i / 2 + 1)
                : reserve(id, 100 + i).getStatusCode().value());
        assertThat(statuses).isSubsetOf(201, 204, 409);
        assertThat(statuses).filteredOn(status -> status == 204).hasSize(8);
        int booked = (int) statuses.stream().filter(status -> status == 201).count();
        assertState(id, booked, 8 - booked);
    }

    @Test
    void databaseRejectionRollsBackThePrecedingStockChange() {
        long id = createProduct(1).id();
        // Bypass HTTP validation to force the INSERT to fail after the stock UPDATE.
        assertThatThrownBy(() -> service.reserve(id, 0)).isInstanceOf(DataIntegrityViolationException.class);
        assertState(id, 0, 1);
    }

    private Product createProduct(int stock) {
        var result = http.postForEntity("/products", Map.of("name", "주말 이용권", "stock", stock), Product.class);
        assertThat(result.getStatusCode().value()).isEqualTo(201);
        Product product = result.getBody();
        assertThat(product).isNotNull();
        assertThat(product.name()).isEqualTo("주말 이용권");
        assertThat(product.initialStock()).isEqualTo(stock);
        return product;
    }

    private ResponseEntity<String> reserve(long id, long userId) {
        return http.postForEntity("/products/{id}/reservations", Map.of("userId", userId), String.class, id);
    }

    private int cancel(long id, long userId) {
        return http.exchange("/products/{id}/reservations/{userId}", HttpMethod.DELETE,
                HttpEntity.EMPTY, String.class, id, userId).getStatusCode().value();
    }

    private void assertState(long id, int expectedBookings, int expectedStock) {
        int rows = jdbc.sql("SELECT COUNT(*) FROM reservations WHERE product_id = ?")
                .param(id).query(Integer.class).single();
        Product product = http.getForObject("/products/{id}", Product.class, id);
        assertThat(rows).isEqualTo(expectedBookings);
        assertThat(jdbc.sql("SELECT COUNT(DISTINCT user_id) FROM reservations WHERE product_id = ?")
                .param(id).query(Integer.class).single()).isEqualTo(rows);
        assertThat(product).isNotNull();
        assertThat(product.name()).isEqualTo("주말 이용권");
        assertThat(product.remainingStock()).isEqualTo(expectedStock);
        assertThat(product.remainingStock() + rows).isEqualTo(product.initialStock());
    }

    private List<Integer> race(int requests, IntFunction<Integer> action) throws Exception {
        return ConcurrentRequests.run(requests, Math.min(16, requests), action).results();
    }
}
