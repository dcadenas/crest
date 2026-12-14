-- Track the bound foreground agent PID for shell-hosted terminals so exiting
-- the agent back to its shell marks the incarnation lost and blocks terminal input.
ALTER TABLE incarnations ADD COLUMN bound_foreground_pid INTEGER;
