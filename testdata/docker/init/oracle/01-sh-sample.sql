-- Sales History (SH)-inspired realistic Oracle dataset for RL Probe local testing
ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE USER rl_test IDENTIFIED BY "LocalTestPass123!" QUOTA UNLIMITED ON USERS;
GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE TO rl_test;
GRANT SELECT_CATALOG_ROLE TO rl_test;

CREATE TABLE rl_test.channels (
    channel_id NUMBER(4) PRIMARY KEY,
    channel_desc VARCHAR2(50) NOT NULL,
    channel_class VARCHAR2(30) NOT NULL
);

CREATE TABLE rl_test.products (
    prod_id NUMBER(6) PRIMARY KEY,
    prod_name VARCHAR2(100) NOT NULL,
    prod_category VARCHAR2(50) NOT NULL,
    prod_list_price NUMBER(8,2) NOT NULL
);

CREATE TABLE rl_test.customers (
    cust_id NUMBER(8) PRIMARY KEY,
    cust_first_name VARCHAR2(40) NOT NULL,
    cust_last_name VARCHAR2(40) NOT NULL,
    cust_email VARCHAR2(100) UNIQUE,
    country_iso CHAR(2) NOT NULL
);

CREATE TABLE rl_test.sales (
    sale_id NUMBER(10) PRIMARY KEY,
    prod_id NUMBER(6) NOT NULL REFERENCES rl_test.products(prod_id),
    cust_id NUMBER(8) NOT NULL REFERENCES rl_test.customers(cust_id),
    channel_id NUMBER(4) NOT NULL REFERENCES rl_test.channels(channel_id),
    sale_date DATE NOT NULL,
    quantity_sold NUMBER(6) NOT NULL,
    amount_sold NUMBER(10,2) NOT NULL
);

INSERT INTO rl_test.channels VALUES (1, 'Direct Sales', 'Direct');
INSERT INTO rl_test.channels VALUES (2, 'Internet', 'Indirect');
INSERT INTO rl_test.channels VALUES (3, 'Partners', 'Others');

INSERT INTO rl_test.products VALUES (101, 'Envoy 256MB Server', 'Hardware', 1299.00);
INSERT INTO rl_test.products VALUES (102, 'Y Box Analytics Suite', 'Software', 499.00);
INSERT INTO rl_test.products VALUES (103, 'Extension Cable 5m', 'Peripherals', 19.99);

INSERT INTO rl_test.customers VALUES (1001, 'Carlos', 'Mendoza', 'carlos.mendoza@example.org', 'CL');
INSERT INTO rl_test.customers VALUES (1002, 'Lucia', 'Fernandez', 'lucia.fernandez@example.org', 'AR');

INSERT INTO rl_test.sales VALUES (1, 101, 1001, 1, DATE '2026-01-15', 1, 1299.00);
INSERT INTO rl_test.sales VALUES (2, 102, 1002, 2, DATE '2026-01-16', 2, 998.00);
INSERT INTO rl_test.sales VALUES (3, 103, 1001, 2, DATE '2026-01-17', 5, 99.95);

CREATE OR REPLACE VIEW rl_test.sales_summary_v AS
SELECT p.prod_category, c.channel_desc, SUM(s.amount_sold) AS total_amount
FROM rl_test.sales s
JOIN rl_test.products p ON s.prod_id = p.prod_id
JOIN rl_test.channels c ON s.channel_id = c.channel_id
GROUP BY p.prod_category, c.channel_desc;

COMMIT;
