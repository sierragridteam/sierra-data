-- Grid store schema version 16: what a heard packet says, for the two
-- cases that are published.
--
--   mesh_heard_messages  the text of a PUBLIC channel message (the channels
--                        in grid.meshcore.messageChannels, nothing else),
--                        with the sender's name as typed into a radio.
--   mesh_heard_adverts   the node an advert announces (its public key,
--                        whose signature the gateway's bridge checked).
--
-- One row a PACKET (its hash), not a row a copy: nine radios hearing a
-- message store its text once, and a hash is its payload's, so every copy
-- says the same. first_heard_at is the earliest record of the hash by a
-- radio whose record is kept (unix ms); it orders the message list and
-- tells the prune which rows to look at. The rows hold no receiver: which
-- radios heard the packet stays in mesh_heard, and a row here whose hash
-- has no record left there is deleted with the last of them (the prune,
-- and the purge of a radio in grid.meshcore.heardForget).
--
-- Why side tables and not columns on mesh_heard: a column would repeat a
-- 64-character key on every copy of every advert (most of the table), and
-- reading one node's adverts would need an index on it, which a migration
-- cannot build on a table with rows without blocking its writers (see
-- 0015). These tables are new and empty, so their indexes cost nothing to
-- make, and nothing here touches mesh_heard: the previous server version,
-- which knows neither table, reads and writes beside this as before.
CREATE TABLE IF NOT EXISTS mesh_heard_messages (
    hash           TEXT PRIMARY KEY,
    first_heard_at BIGINT NOT NULL,
    channel        TEXT NOT NULL,   -- the channel's name: "Public", "#fire"
    sender         TEXT NOT NULL,   -- as typed; proves nothing
    sender_key     TEXT NOT NULL DEFAULT '',  -- meshheard.SenderKey(sender): what a "sender:" takedown compares
    body           TEXT NOT NULL,
    sent_at        BIGINT NOT NULL  -- unix seconds, by the sender's clock
);
CREATE INDEX IF NOT EXISTS mesh_heard_messages_first ON mesh_heard_messages (first_heard_at);
CREATE INDEX IF NOT EXISTS mesh_heard_messages_channel ON mesh_heard_messages (channel, first_heard_at);

CREATE TABLE IF NOT EXISTS mesh_heard_adverts (
    hash           TEXT PRIMARY KEY,
    first_heard_at BIGINT NOT NULL,
    sender         TEXT NOT NULL    -- the announced node's public key, 64 hex
);
CREATE INDEX IF NOT EXISTS mesh_heard_adverts_first ON mesh_heard_adverts (first_heard_at);
CREATE INDEX IF NOT EXISTS mesh_heard_adverts_sender ON mesh_heard_adverts (sender, first_heard_at);
