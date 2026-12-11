-- Grid store schema version 16: what a heard packet says, for the two
-- cases that are published.
--
--   mesh_heard_messages  the text of a PUBLIC channel message (the channels
--                        in grid.meshcore.messageChannels, nothing else),
--                        with the sender's name as typed into a radio.
--   mesh_heard_adverts   the node an advert announces (its public key,
--                        from a payload the ingest verified: its hash is
--                        the record's and it carries the key's signature).
--
-- Both hold only what the ingest verified against the packet's 8-byte
-- hash. proof is the SHA-256 of the verified content (the plaintext or the
-- advert payload, neither of which is stored); a second record with
-- another proof for the same hash sets disputed, and a disputed row is
-- read by nobody. proved_by: the receivers whose own record carried the
-- stored message.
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
    sent_at        BIGINT NOT NULL, -- unix seconds, by the sender's clock
    -- The SHA-256 (hex) of the plaintext the ingest verified against the
    -- packet's hash. A packet hash is 8 bytes: two different plaintexts
    -- with one hash can be made (about 2^32 work), so a second verified
    -- plaintext for a hash does not replace the first, it marks the row
    -- disputed, and a disputed row is read by nobody.
    proof          TEXT NOT NULL DEFAULT '',
    disputed       BOOLEAN NOT NULL DEFAULT false,
    -- The receivers whose own record carried that same plaintext.
    proved_by      TEXT[] NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS mesh_heard_messages_disputed ON mesh_heard_messages (hash) WHERE disputed;
CREATE INDEX IF NOT EXISTS mesh_heard_messages_first ON mesh_heard_messages (first_heard_at);
CREATE INDEX IF NOT EXISTS mesh_heard_messages_channel ON mesh_heard_messages (channel, first_heard_at);

CREATE TABLE IF NOT EXISTS mesh_heard_adverts (
    hash           TEXT PRIMARY KEY,
    first_heard_at BIGINT NOT NULL,
    sender         TEXT NOT NULL,   -- the announced node's public key, 64 hex
    -- As on mesh_heard_messages: the SHA-256 of the advert payload that
    -- verified, and whether another payload verified for the same hash.
    proof          TEXT NOT NULL DEFAULT '',
    disputed       BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS mesh_heard_adverts_disputed ON mesh_heard_adverts (hash) WHERE disputed;
CREATE INDEX IF NOT EXISTS mesh_heard_adverts_first ON mesh_heard_adverts (first_heard_at);
CREATE INDEX IF NOT EXISTS mesh_heard_adverts_sender ON mesh_heard_adverts (sender, first_heard_at);
