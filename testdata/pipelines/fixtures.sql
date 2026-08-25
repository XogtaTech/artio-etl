-- Seed for the test pipelines. Run against a Postgres database, then point
-- connections.json at it: psql -d finance -f fixtures.sql
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
  order_id     bigint,
  cust_id      bigint,
  amount_cents bigint
);
INSERT INTO orders VALUES
  (10, 1,    250),
  (11, 2,    175),
  (12, 3,    990),
  (13, 9,     40),   -- orphan: customer 9 does not exist
  (14, NULL,  15);   -- null key: matches nothing

DROP TABLE IF EXISTS customers;
CREATE TABLE customers (
  cust_id bigint,
  email   text,
  region  text,
  balance double precision
);
INSERT INTO customers VALUES
  (1, 'ada@example.com', 'US',   1250),
  (2, 'bo@example.com',  'US',     99),
  (3, 'cy@example.com',  'EU', 42000.50),
  (4, NULL,              'EU',      0),   -- null email: quality gate catches it
  (5, 'eve@example.com', 'APAC', -17.25);

DROP TABLE IF EXISTS events;
CREATE TABLE events (
  event_id   bigint,
  cust_id    bigint,
  updated_at bigint,
  amount_cents bigint
);
INSERT INTO events VALUES
  (101, 1, 10, 100),
  (102, 1, 20, 150),  -- latest event for customer 1
  (103, 2,  5,  80);
