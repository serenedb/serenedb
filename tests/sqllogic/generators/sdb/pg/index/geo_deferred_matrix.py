import json
import math

from sqllogic_gen import Test, lit

t = Test("Every deferred geo shape. A required geo predicate is checked by a "
         "table filter; the same predicate under OR is checked inline. Both "
         "must return the same rows, as does a table without an index: "
         "mismatches is always 0.", seed=7)
rng = t.rng


def ring(cx, cy, w, h):
    return [[cx, cy], [cx + w, cy], [cx + w, cy + h], [cx, cy + h], [cx, cy]]


def rnd(lo, hi):
    return round(rng.uniform(lo, hi), 6)


def random_shape(i):
    far = i % 17 == 0
    cx = rnd(-10.0, 10.0) if far else rnd(37.580, 37.640)
    cy = rnd(-10.0, 10.0) if far else rnd(55.700, 55.745)
    kind = i % 10
    if kind in (0, 1, 2):
        return {"type": "Point", "coordinates": [cx, cy]}
    if kind == 3:
        w, h = rnd(0.0005, 0.008), rnd(0.0005, 0.008)
        return {"type": "Polygon", "coordinates": [ring(cx, cy, w, h)]}
    if kind == 4:
        w, h = rnd(0.004, 0.015), rnd(0.004, 0.015)
        hole = ring(cx + w / 4, cy + h / 4, w / 2, h / 2)
        hole.reverse()
        return {"type": "Polygon",
                "coordinates": [ring(cx, cy, w, h), hole]}
    if kind == 5:
        return {"type": "LineString",
                "coordinates": [[cx, cy], [cx + rnd(0.0005, 0.006), cy + rnd(-0.004, 0.004)]]}
    if kind == 6:
        return {"type": "MultiPoint",
                "coordinates": [[cx, cy], [cx + rnd(0.0005, 0.008), cy + rnd(0.0005, 0.008)]]}
    if kind == 7:
        return {"type": "MultiLineString",
                "coordinates": [[[cx, cy], [cx + 0.002, cy + 0.001]],
                                [[cx + 0.003, cy], [cx + 0.005, cy + 0.002]]]}
    if kind == 9:
        w, h = rnd(0.004, 0.015), rnd(0.004, 0.015)
        return {"type": "Polygon",
                "coordinates": [ring(cx, cy, w, h),
                                ring(cx + w / 4, cy + h / 4, w / 2, h / 2)]}
    return {"type": "MultiPolygon",
            "coordinates": [[ring(cx, cy, 0.004, 0.004)],
                            [ring(cx + 0.01, cy + 0.01, 0.003, 0.006)]]}


def wkt(shape):
    def pts(coords):
        return ", ".join(f"{x} {y}" for x, y in coords)
    kind, c = shape["type"], shape["coordinates"]
    if kind == "Point":
        return f"POINT({c[0]} {c[1]})"
    if kind == "LineString":
        return f"LINESTRING({pts(c)})"
    if kind == "Polygon":
        return "POLYGON(" + ", ".join(f"({pts(r)})" for r in c) + ")"
    if kind == "MultiPoint":
        return "MULTIPOINT(" + ", ".join(f"({x} {y})" for x, y in c) + ")"
    if kind == "MultiLineString":
        return "MULTILINESTRING(" + ", ".join(f"({pts(l)})" for l in c) + ")"
    return "MULTIPOLYGON(" + ", ".join(
        "(" + ", ".join(f"({pts(r)})" for r in p) + ")" for p in c) + ")"


def geojson(shape):
    return f"'{lit(json.dumps(shape, separators=(',', ':')))}'"


ROWS = 2000
shapes = [random_shape(i) for i in range(ROWS)]
points = [s for s in shapes if s["type"] == "Point"]

polys = [s for s in shapes if s["type"] == "Polygon" and s["coordinates"][0][0][0] > 30]
big = [s for s in polys if len(s["coordinates"]) > 1]
outlier = next(s for s in shapes if s["type"] == "Point" and s["coordinates"][0] < 30)


def inner(shape, dx=0.0003, size=0.0004):
    x, y = shape["coordinates"][0][0]
    return ring(x + dx, y + dx, size, size)


QUERIES = [
    {"type": "Polygon", "coordinates": [ring(37.600, 55.715, 0.006, 0.006)]},
    {"type": "Polygon", "coordinates": [ring(37.590, 55.705, 0.020, 0.015)]},
    {"type": "Polygon", "coordinates": [ring(37.570, 55.690, 0.090, 0.070)]},
    {"type": "Polygon", "coordinates": [ring(37.585, 55.702, 0.050, 0.040),
                                        list(reversed(ring(37.600, 55.712, 0.020, 0.015)))]},
    {"type": "Polygon", "coordinates": [ring(-5.0, -5.0, 10.0, 10.0)]},
    {"type": "Point", "coordinates": [polys[0]["coordinates"][0][0][0] + 0.0001,
                                      polys[0]["coordinates"][0][0][1] + 0.0001]},
    {"type": "Point", "coordinates": [polys[1]["coordinates"][0][0][0] + 0.0002,
                                      polys[1]["coordinates"][0][0][1] + 0.0002]},
    {"type": "LineString", "coordinates": [[37.580, 55.700], [37.640, 55.745]]},
    {"type": "LineString", "coordinates": [[polys[2]["coordinates"][0][0][0] + 0.0001,
                                            polys[2]["coordinates"][0][0][1] + 0.0001],
                                           [polys[2]["coordinates"][0][0][0] + 0.0003,
                                            polys[2]["coordinates"][0][0][1] + 0.0002]]},
    {"type": "MultiPolygon", "coordinates": [[ring(37.585, 55.705, 0.010, 0.010)],
                                             [ring(37.620, 55.730, 0.012, 0.008)]]},
    {"type": "MultiPoint", "coordinates": [[37.61, 55.72], [37.62, 55.73]]},
    {"type": "Polygon", "coordinates": [inner(polys[0])]},
    {"type": "Polygon", "coordinates": [inner(big[0])]},
    {"type": "Polygon", "coordinates": [inner(big[1], 0.0002, 0.0002)]},
    {"type": "MultiPolygon", "coordinates": [[inner(big[0])], [inner(big[0], 0.0008, 0.0002)]]},
]
CENTROIDS = [[37.610, 55.722], [37.585, 55.703], [37.640, 55.745], outlier["coordinates"]]
RADII = [150, 800, 2500, 6000]


def geo_predicates(field, as_geometry=False, contains="ST_Contains"):
    preds = []
    for q in QUERIES:
        shape = geojson(q)
        if as_geometry:
            shape = f"'{wkt(q)}'::GEOMETRY('OGC:CRS84')"
        preds += [f"ST_Intersects({field}, {shape})",
                  f"ST_Intersects({shape}, {field})",
                  f"{contains}({shape}, {field})",
                  f"{contains}({field}, {shape})"]
    for c in CENTROIDS:
        centroid = f"'{json.dumps({'type': 'Point', 'coordinates': c})}'"
        if as_geometry:
            centroid = f"'POINT({c[0]} {c[1]})'::GEOMETRY('OGC:CRS84')"
        for r in RADII:
            preds.append(f"ST_Distance_Centroid({field}, {centroid}) < {r}")
            preds.append(f"ST_Distance_Centroid({field}, {centroid}) <= {r}")
            for lo in (0, r // 3):
                for incl_min in ("true", "false"):
                    for incl_max in ("true", "false"):
                        preds.append(
                            f"ST_Distance_Between({field}, {centroid}, {lo}, {r}, "
                            f"{incl_min}, {incl_max})")
    return preds


CONTEXTS = ["", " AND id % 3 = 0",
            " AND ST_Intersects(geo, '{\"type\":\"Polygon\",\"coordinates\":"
            "[[[37.595,55.705],[37.630,55.705],[37.630,55.735],[37.595,55.735],[37.595,55.705]]]}')"]


def check(idx, pred, extra, plain=None):
    found = f"SELECT id FROM {idx} WHERE {pred}{extra}"
    t.same_rows(found, f"SELECT id FROM {idx} WHERE (({pred}) OR id < 0){extra}")
    if plain:
        t.same_rows(found, f"SELECT id FROM {plain} WHERE {pred}{extra}")


DICTS = {
    "gdm_shape": "encode_geojson()",
    "gdm_centroid": "encode_geojson(type := 'centroid')",
    "gdm_point": "encode_geojson(type := 'point')",
    "gdm_wkb": "encode_geojson(coding := 'wkb')",
    "gdm_few_cells": "encode_geojson(max_cells := 3, min_level := 2, level_mod := 2)",
    "gdm_centroid_wkb": "encode_geojson(type := 'centroid', coding := 'wkb')",
    "gdm_geopoint": "encode_geopoint('lat', 'lng')",
}
for name, template in DICTS.items():
    t.dictionary(name, template)

JSON_INDEXES = ["gdm_shape", "gdm_centroid", "gdm_point", "gdm_wkb",
                "gdm_few_cells", "gdm_centroid_wkb"]
WHOLE_SHAPES = ["gdm_shape", "gdm_wkb", "gdm_few_cells"]


def json_table():
    t.table("gdm", "id INTEGER PRIMARY KEY, geo JSON")
    t.insert("gdm", (f"({i}, {geojson(shapes[i])})" for i in range(ROWS)))


for name in JSON_INDEXES:
    for extra in CONTEXTS:
        t.part()
        json_table()
        t.index(f"{name}_idx", "gdm", f"id, geo {name}")
        plain = None
        if name in WHOLE_SHAPES:
            plain = "gdm_plain"
            t.statement("CREATE TABLE gdm_plain AS SELECT * FROM gdm")
        t.section(f"JSON column, {DICTS[name]}.")
        for pred in geo_predicates("geo"):
            check(f"{name}_idx", pred, extra, plain)

SHAPE_COLUMNS = {"gdm_g": ("GEOMETRY('OGC:CRS84')", "ST_Contains"),
                 "gdm_gg": ("GEOGRAPHY", "ST_Covers")}


def shape_table(name):
    t.table(name, f"id INTEGER PRIMARY KEY, geo {SHAPE_COLUMNS[name][0]}")
    t.insert(name, (f"({i}, '{wkt(shapes[i])}')" for i in range(ROWS)))
    t.index(f"{name}_idx", name, "id, geo")
    t.statement(f"CREATE TABLE {name}_plain AS SELECT * FROM {name}")


for name, (type_name, contains) in SHAPE_COLUMNS.items():
    for as_geometry in (False, True):
        for extra in CONTEXTS[:2]:
            t.part()
            shape_table(name)
            t.section(f"{type_name} column, GeoJSON and GEOMETRY query shapes.")
            for pred in geo_predicates("geo", as_geometry, contains):
                check(f"{name}_idx", pred, extra, f"{name}_plain")

for extra in CONTEXTS[:2]:
    t.part()
    t.table("gdm_p", "id INTEGER PRIMARY KEY, geo JSON")
    t.insert("gdm_p", (f"({i}, '{{\"lat\":{s['coordinates'][1]},\"lng\":{s['coordinates'][0]}}}')"
                       for i, s in enumerate(points)), chunk=None)
    t.index("gdm_p_idx", "gdm_p", "id, geo gdm_geopoint")
    t.section("encode_geopoint over latitude and longitude fields.")
    for pred in geo_predicates("geo"):
        check("gdm_p_idx", pred, extra)

def first_point(shape):
    c = shape["coordinates"]
    while isinstance(c[0], list):
        c = c[0]
    return c


def metres(a, b):
    dx = (a[0] - b[0]) * 111320 * math.cos(math.radians((a[1] + b[1]) / 2))
    return math.hypot(dx, (a[1] - b[1]) * 110540)


def probed_ids(rows):
    ring = QUERIES[0]["coordinates"][0]
    lo, hi = ring[0], ring[2]
    inside = [i for i, s in enumerate(rows)
              if lo[0] <= first_point(s)[0] <= hi[0] and lo[1] <= first_point(s)[1] <= hi[1]]
    by_distance = sorted(range(len(rows)),
                         key=lambda i: metres(first_point(rows[i]), CENTROIDS[0]))
    beyond = [i for i in by_distance if 850 < metres(first_point(rows[i]), CENTROIDS[0])]
    far = [i for i, s in enumerate(rows) if first_point(s)[0] < 30]
    ids = sorted(set(inside[:2] + by_distance[:3] + beyond[:1] + far[:1]))
    return f" AND id IN ({', '.join(map(str, ids))})"


def probed(preds):
    return [preds[i] for i in (0, 2, 3, 70, 71, 76, 77, 78, 79)]


PROBED = probed_ids(shapes)

for name in JSON_INDEXES:
    t.part()
    json_table()
    t.index(f"{name}_idx", "gdm", f"id, geo {name}")
    t.section(f"JSON column, {DICTS[name]}, the geo predicate probed for a few ids.")
    for pred in probed(geo_predicates("geo")):
        check(f"{name}_idx", pred, PROBED)

for name, (type_name, contains) in SHAPE_COLUMNS.items():
    for as_geometry in (False, True):
        t.part()
        shape_table(name)
        t.section(f"{type_name} column, the geo predicate probed for a few ids.")
        for pred in probed(geo_predicates("geo", as_geometry, contains)):
            check(f"{name}_idx", pred, PROBED, f"{name}_plain")

t.part()
t.table("gdm_p", "id INTEGER PRIMARY KEY, geo JSON")
t.insert("gdm_p", (f"({i}, '{{\"lat\":{s['coordinates'][1]},\"lng\":{s['coordinates'][0]}}}')"
                   for i, s in enumerate(points)), chunk=None)
t.index("gdm_p_idx", "gdm_p", "id, geo gdm_geopoint")
t.section("encode_geopoint over latitude and longitude fields, the geo predicate probed for a few ids.")
for pred in probed(geo_predicates("geo")):
    check("gdm_p_idx", pred, probed_ids(points))

t.part()
json_table()
t.table("gdm_s", "id INTEGER, geo JSON")
t.index("gdm_s_idx", "gdm_s", "id, geo gdm_shape")
t.statement("INSERT INTO gdm_s SELECT id, geo FROM gdm")
t.section("Search table.")
for pred in geo_predicates("geo"):
    check("gdm_s_idx", pred, "")

t.write()
