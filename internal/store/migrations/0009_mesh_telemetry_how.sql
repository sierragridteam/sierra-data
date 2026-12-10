-- Grid store schema version 9: mesh_telemetry.how, how a row's reading came
-- about. '' is a read (the monitor asked the node for its status), and every
-- row written before this column existed. 'push' is telemetry the node sent
-- by itself (MeshCore 1.19): such a row holds the battery and temperature
-- gauges only, its counters are 0 and were not read, and nothing that works
-- with counters (rates, reboots, the repeated-read check) may use it.
--
-- Additive, with a DEFAULT: the previous release's writer inserts without it.
ALTER TABLE mesh_telemetry ADD COLUMN how text NOT NULL DEFAULT '';
