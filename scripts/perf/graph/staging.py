from common import fill


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


def columns(conn, source):
    return [row[0] for row in conn.execute(f"DESCRIBE SELECT * FROM '{source}'").fetchall()]


def vertex_select(conn, vertex, source, key):
    parts = [f"{quoted(c)} AS {quoted(key)}" if c == vertex.key else quoted(c) for c in columns(conn, source)]
    return f"SELECT {', '.join(parts)} FROM '{source}'"


def edge_select(conn, edge, source, start, end, params, key_type=""):
    names = columns(conn, source)

    def key(name):
        return f"CAST({quoted(name)} AS {key_type})" if key_type else quoted(name)

    def side(first, second):
        parts = []
        for name in names:
            if name == edge.src:
                parts.append(f"{key(first)} AS {quoted(start)}")
            elif name == edge.dst:
                parts.append(f"{key(second)} AS {quoted(end)}")
            else:
                parts.append(quoted(name))
        return f"SELECT {', '.join(parts)} FROM '{source}'"

    return (f"{side(edge.src, edge.dst)} UNION ALL {side(edge.dst, edge.src)} "
            f"WHERE {fill(edge.reversed, params)}")
