VACUUM (FLUSH_TABLE) hits;
SET sdb_compact_target_segments = 8;
VACUUM (COMPACT_TABLE) hits;
