CREATE ROLE protrus_orders LOGIN PASSWORD 'protrus_orders_test';
CREATE SCHEMA orders;
CREATE SCHEMA other;
CREATE TABLE orders.records (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE other.records (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
INSERT INTO orders.records (id, payload) VALUES (1, 'postgres-live');
GRANT USAGE ON SCHEMA orders TO protrus_orders;
GRANT SELECT ON orders.records TO protrus_orders;
