-- Grid store schema version 12: mesh_checks.settled, mesh_checks.echoed,
-- and one row per packet.
--
-- settled: the check's outcomes are no longer recomputed (its raw record
-- is below the prune floor, or it is more than a day old), so the
-- maintenance tick looks at a day of checks, not a week.
--
-- echoed: the sender's own radio recorded a repeat of the check's packet.
-- That says nothing of reach and is not published as reach; it is kept as
-- evidence that the hash the relay worked out is the hash of the packet
-- that went out (see 0013).
--
-- mesh_checks_packet: the same packet (sender, hash, send time) is held
-- once, whatever id a report gives it, so a replayed report under new ids
-- is not counted twice.
--
-- The index the check lookup needs, mesh_heard (hash), is created with its
-- table in 0010 (which no release has run without this file), so no index
-- is built here on a table that already holds rows.
--
-- Additive: two columns with defaults, two indexes on a table new in
-- version 11, which no release has run without this one.
ALTER TABLE mesh_checks ADD COLUMN settled boolean NOT NULL DEFAULT false;
ALTER TABLE mesh_checks ADD COLUMN echoed boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX mesh_checks_packet ON mesh_checks (sender, hash, sent_at);
CREATE INDEX mesh_checks_unsettled ON mesh_checks (sent_at) WHERE NOT settled;
