-- Grid store schema version 12: mesh_checks.settled, mesh_checks.echoed,
-- one row per packet, and the index the check lookup needs.
--
-- settled: every receiver's outcome for the check can no longer change (its
-- raw record is below the prune floor, or every receiver heard it), so the
-- maintenance tick skips it instead of recomputing a week of checks each
-- time.
--
-- echoed: the sender's own radio recorded a repeat of the check's packet.
-- That says nothing of reach and is not published as reach; it is kept as
-- evidence that the hash the relay worked out is the hash of the packet
-- that went out. A sender none of whose checks was ever heard by anyone,
-- itself included, is reported as unverified instead of as 0% delivered.
--
-- mesh_checks_packet: the same packet (sender, hash, send time) is held
-- once, whatever id a report gives it, so a replayed report under new ids
-- is not counted twice.
--
-- mesh_heard_hash: the check lookup finds a packet's copies by hash.
--
-- Additive: two columns with defaults, three indexes. mesh_checks is new in
-- version 11, which no release has run without this one.
ALTER TABLE mesh_checks ADD COLUMN settled boolean NOT NULL DEFAULT false;
ALTER TABLE mesh_checks ADD COLUMN echoed boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX mesh_checks_packet ON mesh_checks (sender, hash, sent_at);
CREATE INDEX mesh_checks_unsettled ON mesh_checks (sent_at) WHERE NOT settled;
CREATE INDEX mesh_heard_hash ON mesh_heard (hash);
