-- Phase 5 demo domain, used only by the idempotency proof
-- (src/test/idempotency.ts). Like processed_by_log, it is not part of the
-- queue itself.
--
-- A balance credit is the classic non-idempotent effect:
-- `balance = balance + amount` applied twice is a double payment. If
-- duplicate delivery can't double-credit this table, the ledger works.
CREATE TABLE demo_accounts (
    id      TEXT PRIMARY KEY,
    balance BIGINT NOT NULL DEFAULT 0
);
