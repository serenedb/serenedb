CREATE TABLE Vertex AS SELECT id FROM read_parquet({{vertices}});

CREATE TABLE Kron AS
SELECT src, dst, weight FROM read_parquet({{kron}})
UNION ALL
SELECT dst, src, weight FROM read_parquet({{kron}});

CREATE PROPERTY GRAPH kron
    VERTEX TABLES (Vertex)
    EDGE TABLES (Kron SOURCE KEY (src) REFERENCES Vertex (id) DESTINATION KEY (dst) REFERENCES Vertex (id) LABEL Kron);

CREATE TABLE Urand AS
SELECT src, dst, weight FROM read_parquet({{urand}})
UNION ALL
SELECT dst, src, weight FROM read_parquet({{urand}});

CREATE PROPERTY GRAPH urand
    VERTEX TABLES (Vertex)
    EDGE TABLES (Urand SOURCE KEY (src) REFERENCES Vertex (id) DESTINATION KEY (dst) REFERENCES Vertex (id) LABEL Urand);
