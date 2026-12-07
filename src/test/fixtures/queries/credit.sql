-- Test fixture: a non-idempotent write (applied twice, it double-credits).
UPDATE demo_accounts SET balance = balance + $2 WHERE id = $1 RETURNING id, balance
