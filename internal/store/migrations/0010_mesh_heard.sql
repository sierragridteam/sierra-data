-- Grid store schema version 10: mesh_heard, mesh_heard_windows,
-- mesh_heard_hourly, mesh_heard_state.
--
-- What gateway radios heard while they listened (the mesh.heard ingest
-- stream): which packet, how it travelled and how strong it was. Never a
-- packet's payload, and for a direct message no source or destination. A
-- receiver is named by its radio's public key only, never by a gateway.
--
-- mesh_heard is one row per packet received, mesh_heard_windows one per
-- stretch of listening a bridge reported: an hour a window covers with no
-- packet row is "listened, heard nothing", and an hour no window covers is
-- "not listening", which is unknown and not zero. A window is [from_at,
-- to_at): one that ends on the hour does not reach into the next, and a
-- record stamped at its window's end is filed a millisecond before it. (receiver, boot, seq) names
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
-- Radio checks (0011) find a packet's copies by its hash.
CREATE INDEX mesh_heard_hash ON mesh_heard (hash);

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
  network_channel_messages integer NOT NULL DEFAULT 0, -- distinct channel-text hashes ANY receiver heard that hour
  network_direct_messages  integer NOT NULL DEFAULT 0, -- distinct direct-text hashes ANY receiver heard that hour
  -- What this receiver is compared with: only what OTHER receivers heard
  -- while this one was listening, so a radio that listened part of the hour
  -- is not measured against the whole of it, and one that listened alone
  -- is measured against nothing.
  others_packets    integer NOT NULL DEFAULT 0, -- distinct flood hashes another receiver heard inside this one's windows
  shared_packets    integer NOT NULL DEFAULT 0, -- of those, the ones this receiver heard too
  other_receivers   integer NOT NULL DEFAULT 0, -- other receivers listening at some moment this one was
  updated_at        bigint NOT NULL,            -- unix seconds
  PRIMARY KEY (receiver, hour)
);
CREATE INDEX mesh_heard_hourly_hour ON mesh_heard_hourly (hour);

-- One row: the greatest cutoff the prune has ever run with (unix seconds,
-- an hour's start). Raw rows of hours before it may be gone, so the rollup
-- never recomputes such an hour, whatever retention it is later run with:
-- raising grid.meshcore.heardRetention, or a clock set back, must not
-- shrink an hour that was counted while its rows existed.
CREATE TABLE mesh_heard_state (
  id            integer PRIMARY KEY CHECK (id = 1),
  pruned_before bigint NOT NULL DEFAULT 0,
  -- The start of the hour the last rollup ran in (unix seconds): every
  -- hour before it has been computed from what had arrived by then. A
  -- reader leaves out the hours from it on, so a rollup that is behind
  -- reads as hours missing, not as hours in which little was heard.
  rolled_up_through bigint NOT NULL DEFAULT 0
);
INSERT INTO mesh_heard_state (id, pruned_before, rolled_up_through) VALUES (1, 0, 0);
