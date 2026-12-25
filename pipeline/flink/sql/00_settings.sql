-- Riptide Flink SQL, part 1 of 4: session settings.
-- Files in this directory are concatenated in name order and submitted by ../submit.sh.
-- ${...} placeholders are filled in by that script; nothing here is typed by hand at runtime.

SET 'pipeline.name' = 'riptide';

-- All timestamps are UTC. Windows are aligned to the Unix epoch.
SET 'table.local-time-zone' = 'UTC';

-- A partition that stays silent this long stops holding the watermark back (see DECISIONS.md,
-- "Watermarks"). Without it, one disconnected exchange would freeze every candle.
SET 'table.exec.source.idle-timeout' = '${SOURCE_IDLE_TIMEOUT}';

-- A NULL in a NOT NULL sink column is a bug in a query: fail loudly instead of writing it.
SET 'table.exec.sink.not-null-enforcer' = 'ERROR';
