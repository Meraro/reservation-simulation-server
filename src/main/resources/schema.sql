CREATE TABLE IF NOT EXISTS products (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    initial_stock INTEGER NOT NULL CHECK (initial_stock >= 0),
    remaining_stock INTEGER NOT NULL CHECK (remaining_stock BETWEEN 0 AND initial_stock)
);

CREATE TABLE IF NOT EXISTS reservations (
    product_id BIGINT NOT NULL REFERENCES products(id),
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    PRIMARY KEY (product_id, user_id)
);
