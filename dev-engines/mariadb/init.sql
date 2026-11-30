-- Lab schema for DataSync CDC. The image already creates database `lab` and user `datasync`.
GRANT SELECT, REPLICATION SLAVE, BINLOG MONITOR ON *.* TO 'datasync'@'%';
FLUSH PRIVILEGES;

USE lab;

CREATE TABLE customers (
  customer_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  email VARCHAR(120) NOT NULL,
  full_name VARCHAR(120) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uq_customers_email (email)
);

CREATE TABLE orders (
  order_id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  customer_id INT NOT NULL,
  status VARCHAR(20) NOT NULL,
  total_cents INT NOT NULL,
  ordered_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (customer_id)
);

CREATE TABLE order_items (
  order_item_id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_id BIGINT NOT NULL,
  sku VARCHAR(40) NOT NULL,
  qty INT NOT NULL,
  unit_cents INT NOT NULL,
  CONSTRAINT fk_items_order FOREIGN KEY (order_id) REFERENCES orders (order_id)
);

INSERT INTO customers (email, full_name) VALUES
  ('ada@example.com', 'Ada Lovelace'),
  ('alan@example.com', 'Alan Turing'),
  ('grace@example.com', 'Grace Hopper');

INSERT INTO orders (customer_id, status, total_cents) VALUES
  (1, 'paid', 4500),
  (2, 'open', 1200);

INSERT INTO order_items (order_id, sku, qty, unit_cents) VALUES
  (1, 'BOOK-CDC', 1, 2500),
  (1, 'MUG-ROW', 2, 1000),
  (2, 'STICKER-GTID', 4, 300);
