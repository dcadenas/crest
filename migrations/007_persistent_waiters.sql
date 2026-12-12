-- Opt in only. All existing socket clients retain disconnect expiry.
ALTER TABLE agents ADD COLUMN waiter_persistent INTEGER NOT NULL DEFAULT 0
    CHECK (waiter_persistent IN (0, 1));
