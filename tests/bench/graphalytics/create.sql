CREATE TABLE vertex (id BIGINT) WITH (compaction_interval = 0);

CREATE TABLE edge (src BIGINT, dst BIGINT, weight DOUBLE) WITH (compaction_interval = 0);

CREATE TABLE params (
    bfs_source BIGINT,
    sssp_source BIGINT,
    pr_damping DOUBLE,
    pr_iterations INTEGER,
    cdlp_iterations INTEGER
) WITH (compaction_interval = 0);
