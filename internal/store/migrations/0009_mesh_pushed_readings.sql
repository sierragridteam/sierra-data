-- Grid store schema version 9: mesh_pushed_readings.
--
-- What a mesh node sent a monitor by itself (MeshCore 1.19 telemetry push):
-- its battery voltage and temperature at the moment one of them moved. It is
-- not a read of the node's status and has no uptime or counters, so it is
-- kept apart from mesh_telemetry, whose every reader compares counters
-- between consecutive rows. `at` is when the monitor received it (the
-- node's own clock is not trusted). A value is NULL when that push did not
-- carry it.
--
-- A new table: the previous release neither reads nor writes it.
CREATE TABLE mesh_pushed_readings (
  pubkey        text NOT NULL,            -- the node's full public key, lowercase hex
  reporter      text NOT NULL,            -- the monitor it was sent to
  at            bigint NOT NULL,          -- when the monitor received it (unix seconds)
  received_at   bigint NOT NULL,          -- when the Grid first stored it
  battery_volts double precision,
  temperature_c double precision,
  PRIMARY KEY (pubkey, at, reporter)
);
