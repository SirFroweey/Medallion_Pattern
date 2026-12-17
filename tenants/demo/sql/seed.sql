CREATE SCHEMA source;

CREATE TABLE source.customers (
    customer_id integer PRIMARY KEY,
    name text NOT NULL,
    email text NOT NULL,
    address text NOT NULL
);

CREATE TABLE source.orders (
    order_id integer PRIMARY KEY,
    customer_id integer NOT NULL REFERENCES source.customers,
    amount integer NOT NULL CHECK (amount >= 0)
);

CREATE TABLE source.order_items (
    order_id integer NOT NULL REFERENCES source.orders,
    item_id integer NOT NULL,
    PRIMARY KEY (order_id, item_id)
);

INSERT INTO source.customers VALUES
    (1, 'Alex Rivera', 'alex@example.com', '10 Pine St'),
    (2, 'Sam Lee', 'sam@example.com', '20 Oak St');

-- Amounts are stored in cents.
INSERT INTO source.orders VALUES (101, 1, 2500), (102, 1, 1500);
INSERT INTO source.order_items VALUES (101, 1), (101, 2), (102, 1);
