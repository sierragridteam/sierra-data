-- Grid store schema version 13: mesh_checks.heard_any.
--
-- heard_any: at least one other radio recorded the check. With echoed (the
-- sender's own radio recorded a repeat of it, 0012) it is the evidence that
-- the hash the relay worked out for this sender is the hash of the packet
-- that went out. The API reads it for every reach answer (a sender with no
-- such check ever has no share: "nobody hears it" and "not the packet
-- looked for" read the same), so it is a column on the check and not a
-- search through the results each time.
--
-- Additive: one column with a default on a table new in version 11. The
-- backfill touches only checks that have a heard result, on a table no
-- release has written before this one.
ALTER TABLE mesh_checks ADD COLUMN heard_any boolean NOT NULL DEFAULT false;
UPDATE mesh_checks c SET heard_any = true
 WHERE EXISTS (SELECT 1 FROM mesh_check_results r WHERE r.check_id = c.id AND r.outcome = 2);
