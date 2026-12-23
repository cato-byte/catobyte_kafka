CREATE TABLE IF NOT EXISTS orders (
  id         VARCHAR2(36) PRIMARY KEY,
  customer   VARCHAR2(50) NOT NULL,
  amount     NUMBER(12, 2) NOT NULL,
  created_at TIMESTAMP NOT NULL
);
