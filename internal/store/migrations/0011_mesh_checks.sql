-- Grid store schema version 11: mesh_checks, mesh_check_results.
--
-- Radio checks (the mesh.check ingest stream): the relay has a gateway's
-- radio send a short test message on a hashtag channel a few times a day
-- and reports that it did. Because the Grid then knows a packet WAS sent,
-- which the heard-packet record alone never says, it can state whether
-- each other gateway radio received it.
--
-- mesh_checks is one row per check sent. The text is not stored and not
-- sent to the Grid at all: the packet's hash is what a receiver's record is
-- matched on.
--
-- mesh_check_results is one row per check and receiving radio, computed on
-- the mesh maintenance tick from mesh_heard and mesh_heard_windows while
-- those raw rows exist, and kept after they are pruned. outcome: 2 heard, 1
-- missed (the radio was listening through the check and has no record of
-- it), 0 unknown (it was not listening, or its record of that time is
-- incomplete). Unknown is never "not delivered". An outcome only moves up:
-- a record that arrives late turns unknown into missed or heard and missed
-- into heard, and nothing turns a result back once the raw rows are gone.
--
-- Additive: two new tables, nothing an earlier release reads.
CREATE TABLE mesh_checks (
  id          text PRIMARY KEY,       -- the relay's check id, lowercase hex
  sender      text NOT NULL,          -- the sending radio's full public key
  sent_at     bigint NOT NULL,        -- unix ms, by the relay's clock
  hash        text NOT NULL,          -- the packet's hash, 16 hex, as receivers record it
  channel     text NOT NULL,          -- the hashtag channel's name
  received_at bigint NOT NULL         -- unix seconds
);
CREATE INDEX mesh_checks_sent_at ON mesh_checks (sent_at);

CREATE TABLE mesh_check_results (
  check_id    text NOT NULL,
  receiver    text NOT NULL,          -- the receiving radio's full public key
  outcome     smallint NOT NULL,      -- 0 unknown, 1 missed, 2 heard
  hops        smallint,               -- of the first copy received; NULL unless heard
  snr         double precision,
  rssi        integer,
  delay_ms    bigint,                 -- first copy's time less the send time, never negative
  computed_at bigint NOT NULL,        -- unix seconds
  PRIMARY KEY (check_id, receiver)
);
CREATE INDEX mesh_check_results_receiver ON mesh_check_results (receiver);
