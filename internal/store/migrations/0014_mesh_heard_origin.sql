-- Grid store schema version 14: mesh_heard_origin_hourly.
--
-- Where the flooded packets of an hour came into what gateway radios hear:
-- one row per hour in which any receiver heard a flood packet, network-wide
-- (no receiver on it), kept for good like mesh_heard_hourly and recomputed
-- with it while the raw rows exist (Store.RollupMeshHeard).
--
-- Each distinct flood packet of the hour is counted once, in one of four
-- classes, split by kind (channel text, direct text, anything else):
--   first_hand  a receiver heard it with no hops: straight from its sender
--   via_sierra  the first repeater on its path is a node SIERRA monitors
--               or lists as its own (internal/ingest/heard_origin.go)
--   via_other   the first repeater is another known node
--   unknown     the first repeater could not be named (a 1-byte path hash,
--               a node not known, a prefix several nodes carry, a kind
--               whose path is not repeaters, receivers that disagree)
-- This is where a packet was first repeated or heard, an inference about
-- where it came from that can be wrong either way. It is never the sender:
-- nothing here names one, and a direct text packet's ends are not stored
-- anywhere.
--
-- The twelve counts of a row add up to that hour's distinct flood packets
-- (mesh_heard_hourly.network_messages); both leave out SIERRA's own radio
-- checks. An hour with flood packets and NO row here has not been classed
-- (the rollup ran without the mesh nodes); that is not twelve zeros.
--
-- A new table: the previous release neither reads nor writes it.
CREATE TABLE mesh_heard_origin_hourly (
  hour               bigint PRIMARY KEY,         -- the hour's start, unix seconds
  channel_first_hand integer NOT NULL DEFAULT 0, -- channel text (kind 5)
  channel_via_sierra integer NOT NULL DEFAULT 0,
  channel_via_other  integer NOT NULL DEFAULT 0,
  channel_unknown    integer NOT NULL DEFAULT 0,
  direct_first_hand  integer NOT NULL DEFAULT 0, -- direct text (kind 2) that was flooded
  direct_via_sierra  integer NOT NULL DEFAULT 0,
  direct_via_other   integer NOT NULL DEFAULT 0,
  direct_unknown     integer NOT NULL DEFAULT 0,
  other_first_hand   integer NOT NULL DEFAULT 0, -- adverts and everything else
  other_via_sierra   integer NOT NULL DEFAULT 0,
  other_via_other    integer NOT NULL DEFAULT 0,
  other_unknown      integer NOT NULL DEFAULT 0,
  updated_at         bigint NOT NULL             -- unix seconds
);
