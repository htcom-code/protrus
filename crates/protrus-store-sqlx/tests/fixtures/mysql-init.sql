CREATE DATABASE orders;
CREATE DATABASE other;
CREATE USER 'protrus_orders'@'%' IDENTIFIED BY 'protrus_orders_test';
CREATE TABLE orders.records (id INTEGER PRIMARY KEY, payload VARCHAR(128) NOT NULL);
CREATE TABLE other.records (id INTEGER PRIMARY KEY, payload VARCHAR(128) NOT NULL);
INSERT INTO orders.records (id, payload) VALUES (1, 'mysql-live');
GRANT SELECT ON orders.* TO 'protrus_orders'@'%';
FLUSH PRIVILEGES;
