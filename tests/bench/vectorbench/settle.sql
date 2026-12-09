VACUUM (FLUSH_TABLE) items;
SET sdb_compact_target_segments = 8;
VACUUM (COMPACT_TABLE) items;
