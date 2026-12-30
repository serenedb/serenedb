CREATE TABLE literal_import (i INTEGER, s TEXT) WITH (compaction_interval = 0);
CREATE TABLE write_history (id INTEGER) WITH (compaction_interval = 0);
INSERT INTO write_history SELECT i FROM range(1024) r(i);
VACUUM (FLUSH_TABLE) write_history;
