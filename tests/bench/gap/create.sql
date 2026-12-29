CREATE TABLE vertex (id BIGINT) WITH (compaction_interval = 0);

CREATE TABLE kron (src BIGINT, dst BIGINT, weight DOUBLE) WITH (compaction_interval = 0);

CREATE TABLE urand (src BIGINT, dst BIGINT, weight DOUBLE) WITH (compaction_interval = 0);

CREATE PROPERTY GRAPH kron_graph
    VERTEX TABLES (vertex KEY (id))
    EDGE TABLES (
        kron KEY (src, dst)
            SOURCE KEY (src) REFERENCES vertex (id)
            DESTINATION KEY (dst) REFERENCES vertex (id)
    );

CREATE PROPERTY GRAPH urand_graph
    VERTEX TABLES (vertex KEY (id))
    EDGE TABLES (
        urand KEY (src, dst)
            SOURCE KEY (src) REFERENCES vertex (id)
            DESTINATION KEY (dst) REFERENCES vertex (id)
    );
