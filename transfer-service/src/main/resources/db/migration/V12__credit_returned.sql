-- v3 asynchronous settlement: the beneficiary's shard refused the credit and it went back to the sender. The transfer
-- stays COMPLETED (the user's decision); these columns record that its credit was returned, when and why.
ALTER TABLE transfers ADD COLUMN credit_returned_at TIMESTAMPTZ;
ALTER TABLE transfers ADD COLUMN credit_return_reason VARCHAR(100);
