CREATE NODE TABLE Vertex(id INT64, PRIMARY KEY (id));
CREATE REL TABLE Kron(FROM Vertex TO Vertex, weight DOUBLE);
CREATE REL TABLE Urand(FROM Vertex TO Vertex, weight DOUBLE);
COPY Vertex FROM {{vertices}};
COPY Kron FROM {{kron}};
COPY Kron FROM (LOAD FROM {{kron}} RETURN dst, src, weight);
COPY Urand FROM {{urand}};
COPY Urand FROM (LOAD FROM {{urand}} RETURN dst, src, weight);
