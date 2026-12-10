-- Grid store schema version 10: mesh_heard, mesh_heard_windows,
-- mesh_heard_hourly.
--
-- What gateway radios heard while they listened (the mesh.heard ingest
-- stream): which packet, how it travelled and how strong it was. Never a
-- packet's payload, and for a direct message no source or destination. A
-- receiver is named by its radio's public key only, never by a gateway.
--
-- mesh_heard is one row per packet received, mesh_heard_windows one per
-- stretch of listening a bridge reported: an hour a window covers with no
-- packet row is "listened, heard nothing", and an hour no window covers is
-- "not listening", which is unknown and not zero. (receiver, boot, seq) names
-- a bridge's message for good and idx a record in it, so a message handed
-- over twice is stored once.
--
-- Both are raw and pruned after a few days (grid.meshcore.heardRetention).
-- mesh_heard_hourly is the record that stays: a row per receiver and hour it
-- listened in, recomputed from the raw rows while they exist
-- (Store.RollupMeshHeard) and never deleted by the prune.
--
-- heard_at, from_at and to_at are unix MILLISECONDS (the bridge's unit; a
-- packet's copies at two receivers are compared at that grain). received_at
-- and hour are unix seconds, like the rest of the store.
--
-- New tables: the previous release neither reads nor writes them.
CREATE TABLE mesh_heard (
  receiver    text NOT NULL,             -- the hearing radio's full public key, lowercase hex
  boot        text NOT NULL,             -- the bridge run that reported it
  seq         bigint NOT NULL,           -- the message within the run
  idx         integer NOT NULL,          -- the record within the message
  heard_at    bigint NOT NULL,           -- unix ms, by the relay's clock
  hash        text NOT NULL,             -- the firmware's packet hash, 16 hex: the same for every copy
  kind        smallint NOT NULL,         -- MeshCore payload type (2 direct text, 5 channel text, ...)
  route       smallint NOT NULL,         -- 0/1 flood, 2/3 direct
  hops        smallint NOT NULL,
  hash_size   smallint NOT NULL,         -- bytes per hop, 0 when there is no path
  path        text NOT NULL DEFAULT '',  -- hex, hops*hash_size bytes
  snr         double precision NOT NULL, -- dB
  rssi        integer NOT NULL,          -- dBm
  scoped      boolean NOT NULL DEFAULT false,
  channel     text NOT NULL DEFAULT '',  -- a channel packet's 1-byte channel hash, 2 hex
  received_at bigint NOT NULL,           -- when the Grid stored it (unix seconds): the rollup's watermark
  PRIMARY KEY (receiver, boot, seq, idx)
);
CREATE INDEX mesh_heard_heard_at ON mesh_heard (heard_at);
CREATE INDEX mesh_heard_received_at ON mesh_heard (received_at);

CREATE TABLE mesh_heard_windows (
  receiver    text NOT NULL,
  boot        text NOT NULL,
  seq         bigint NOT NULL,
  from_at     bigint NOT NULL,           -- unix ms
  to_at       bigint NOT NULL,           -- unix ms, >= from_at
  lost        integer NOT NULL DEFAULT 0, -- packets received in the stretch that have no row
  received_at bigint NOT NULL,           -- unix seconds
  PRIMARY KEY (receiver, boot, seq)
);
CREATE INDEX mesh_heard_windows_to_at ON mesh_heard_windows (to_at);
CREATE INDEX mesh_heard_windows_received_at ON mesh_heard_windows (received_at);

CREATE TABLE mesh_heard_hourly (
  receiver          text NOT NULL,
  hour              bigint NOT NULL,            -- the hour's start, unix seconds
  packets           integer NOT NULL DEFAULT 0, -- rows: every copy received
  messages          integer NOT NULL DEFAULT 0, -- distinct packet hashes
  flood_messages    integer NOT NULL DEFAULT 0, -- distinct hashes that arrived as a flood
  channel_messages  integer NOT NULL DEFAULT 0, -- distinct hashes of channel text (kind 5)
  direct_messages   integer NOT NULL DEFAULT 0, -- distinct hashes of direct text (kind 2)
  listening_seconds integer NOT NULL DEFAULT 0, -- the hour's part its windows cover, overlaps once
  lost              integer NOT NULL DEFAULT 0, -- of the windows that start in the hour
  network_messages  integer NOT NULL DEFAULT 0, -- distinct flood hashes ANY receiver heard that hour
  updated_at        bigint NOT NULL,            -- unix seconds
  PRIMARY KEY (receiver, hour)
);
CREATE INDEX mesh_heard_hourly_hour ON mesh_heard_hourly (hour);
