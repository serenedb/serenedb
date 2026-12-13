CREATE NODE TABLE Vertex(id INT64, PRIMARY KEY (id));
CREATE REL TABLE Edge(FROM Vertex TO Vertex, weight DOUBLE);
COPY Vertex FROM {{vertices}};
COPY Edge FROM {{edges}};
COPY Edge FROM (LOAD FROM {{edges}} WHERE NOT {{directed}} RETURN dst, src, weight);
