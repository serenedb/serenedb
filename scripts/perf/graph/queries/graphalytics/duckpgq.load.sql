CREATE TABLE Vertex AS SELECT id FROM read_parquet({{vertices}});
CREATE TABLE Edge AS
SELECT src, dst, weight FROM read_parquet({{edges}})
UNION ALL
SELECT dst, src, weight FROM read_parquet({{edges}}) WHERE NOT {{directed}};
CREATE PROPERTY GRAPH graph
    VERTEX TABLES (Vertex)
    EDGE TABLES (Edge SOURCE KEY (src) REFERENCES Vertex (id) DESTINATION KEY (dst) REFERENCES Vertex (id) LABEL Edge);
