ATTACH ':memory:' AS source;
CREATE TABLE source.customers (customer_id, name, email, address);
CREATE TABLE source.orders (order_id, customer_id, amount);
CREATE TABLE source.order_items (order_id, item_id);
INSERT INTO source.customers VALUES (1, ' Alex Rivera ', 'ALEX@EXAMPLE.COM ', ' 10 Pine St '), (2, 'Sam Lee', 'sam@example.com', '20 Oak St');
INSERT INTO source.orders VALUES (101, 1, 2500), (102, 1, 1500);
INSERT INTO source.order_items VALUES (101, 1), (101, 2), (102, 1);
