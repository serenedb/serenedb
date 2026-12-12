VACUUM (FLUSH_TABLE) vertex;
VACUUM (FLUSH_TABLE) edge;
VACUUM (FLUSH_TABLE) params;
SET sdb_compact_target_segments = 8;
VACUUM (COMPACT_TABLE) vertex;
VACUUM (COMPACT_TABLE) edge;
