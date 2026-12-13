CREATE TABLE vertex (id BIGINT) WITH (compaction_interval = 0);

CREATE TABLE kron (src BIGINT, dst BIGINT, weight DOUBLE) WITH (compaction_interval = 0);

CREATE TABLE urand (src BIGINT, dst BIGINT, weight DOUBLE) WITH (compaction_interval = 0);

CREATE TABLE params (graph TEXT, source BIGINT) WITH (compaction_interval = 0);
