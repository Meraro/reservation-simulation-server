package com.example.reservation;

import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import javax.sql.DataSource;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.stereotype.Repository;

@Repository
class ReservationRepository {
    private static final String FIND_PRODUCT =
            "SELECT id, name, initial_stock, remaining_stock FROM products WHERE id = ?";
    private final JdbcClient jdbc;
    private final JdbcTemplate template;
    private final SimpleJdbcInsert productInsert;

    ReservationRepository(JdbcClient jdbc, JdbcTemplate template, DataSource dataSource) {
        this.jdbc = jdbc;
        this.template = template;
        this.productInsert = new SimpleJdbcInsert(dataSource)
                .withTableName("products")
                .usingColumns("name", "initial_stock", "remaining_stock")
                .usingGeneratedKeyColumns("id");
    }

    Product createProduct(String name, int stock) {
        long id = productInsert.executeAndReturnKey(Map.of(
                "name", name, "initial_stock", stock, "remaining_stock", stock)).longValue();
        return new Product(id, name, stock, stock);
    }

    Optional<Product> findProduct(long productId) {
        return jdbc.sql(FIND_PRODUCT)
                .param(productId).query(Product.class).optional();
    }

    Optional<Product> findProduct(long productId, BiConsumer<Double, Double> timings) {
        long started = System.nanoTime();
        record Read(Optional<Product> product, long acquired, long completed) {}
        var read = template.execute((ConnectionCallback<Read>) connection -> {
            long acquired = System.nanoTime();
            try (var statement = connection.prepareStatement(FIND_PRODUCT)) {
                statement.setLong(1, productId);
                try (var rows = statement.executeQuery()) {
                    var product = rows.next()
                            ? Optional.of(new Product(rows.getLong(1), rows.getString(2), rows.getInt(3), rows.getInt(4)))
                            : Optional.<Product>empty();
                    return new Read(product, acquired, System.nanoTime());
                }
            }
        });
        timings.accept((read.acquired() - started) / 1e6, (read.completed() - read.acquired()) / 1e6);
        return read.product();
    }

    Optional<Integer> lockRemainingStock(long productId) {
        return jdbc.sql("SELECT remaining_stock FROM products WHERE id = ? FOR UPDATE")
                .param(productId).query(Integer.class).optional();
    }

    Optional<Boolean> reservationExists(long productId, long userId) {
        return jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM reservations r WHERE r.product_id = p.id AND r.user_id = ?)
                FROM products p WHERE p.id = ?
                """).params(userId, productId).query(Boolean.class).optional();
    }

    boolean takeSeatIfAvailable(long productId) {
        return jdbc.sql("""
                UPDATE products SET remaining_stock = remaining_stock - 1
                WHERE id = ? AND remaining_stock > 0
                """).param(productId).update() == 1;
    }

    void changeStock(long productId, int delta) {
        jdbc.sql("UPDATE products SET remaining_stock = remaining_stock + ? WHERE id = ?")
                .params(delta, productId).update();
    }

    boolean restoreSeatIfBelowInitialStock(long productId) {
        return jdbc.sql("""
                UPDATE products SET remaining_stock = remaining_stock + 1
                WHERE id = ? AND remaining_stock < initial_stock
                """).param(productId).update() == 1;
    }

    boolean addReservation(long productId, long userId) {
        return jdbc.sql("""
                INSERT INTO reservations (product_id, user_id) VALUES (?, ?)
                ON CONFLICT (product_id, user_id) DO NOTHING
                """).params(productId, userId).update() == 1;
    }

    boolean removeReservation(long productId, long userId) {
        return jdbc.sql("DELETE FROM reservations WHERE product_id = ? AND user_id = ?")
                .params(productId, userId).update() == 1;
    }
}
