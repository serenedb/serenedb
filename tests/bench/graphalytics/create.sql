CREATE TABLE vertex (id BIGINT) WITH (compaction_interval = 0);

CREATE TABLE edge (src BIGINT, dst BIGINT, weight DOUBLE) WITH (compaction_interval = 0);

CREATE PROPERTY GRAPH network
    VERTEX TABLES (vertex KEY (id))
    EDGE TABLES (
        edge KEY (src, dst)
            SOURCE KEY (src) REFERENCES vertex (id)
            DESTINATION KEY (dst) REFERENCES vertex (id)
    );
