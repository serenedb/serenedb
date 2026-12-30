from sqllogic_gen import Test

t = Test("A row group stores its shapes as columns of coordinates, and functions read them from there. Every function has "
         "to give the same for a stored shape and for the same shape as WKB, whatever its type, its axes, and what else "
         "the row group holds: NULL, EMPTY, other types, geometry collections. "
         "SET GLOBAL gives this file a server of its own.")

LIFT = "ST_Affine({0}, 1, 0, 0, 0, 1, 0, 0.5, 0.25, 1, 0, 0, i)"
AXES = {"xy": "{0}", "xyz": LIFT.format("ST_Force3DZ({0})"), "xym": "ST_Force3DM({0}, i)",
        "xyzm": LIFT.format("ST_Force4D({0}, 0, i)")}
PLACE = "ST_Point((i * 7) % 60 - 30, (i * 11) % 50 - 25)"
DISK = f"ST_Buffer({PLACE}, 1 + i % 9, 1 + i % 5)"
RING = f"ST_Difference({DISK}, ST_Buffer({PLACE}, 0.5, 1))"
SHAPES = {
    "point": PLACE,
    "line": f"ST_RemovePoint(ST_ExteriorRing({DISK}), 0)",
    "polygon": f"CASE WHEN i % 3 = 0 THEN {DISK} ELSE {RING} END",
    "points": f"ST_Points({DISK})",
    "lines": f"ST_Multi(ST_Boundary({RING}))",
    "polygons": f"ST_Multi(ST_Collect({RING}, ST_Translate({DISK}, 100, 0)))",
}

TEXTS = """
ST_AsText({g}); ST_AsEWKT({g}); ST_AsBinary({g}); ST_AsEWKB({g}); ST_AsHEXEWKB({g}); ST_AsGeoJSON({g}); ST_AsSVG({g});
ST_AsTWKB({g}); {g}::text; {g}::bytea; hash({g}); ST_Summary({g}); ST_GeometryType({g}); GeometryType({g}); ST_SRID({g})"""
NUMBERS = """
ST_Area({g}); ST_Length({g}); ST_Length2D({g}); ST_3DLength({g}); ST_Perimeter({g}); ST_3DPerimeter({g}); ST_NPoints({g});
ST_NRings({g}); ST_NumPoints({g}); ST_NumGeometries({g}); ST_NumInteriorRings({g}); ST_Dimension({g}); ST_CoordDim({g});
ST_NDims({g}); ST_Zmflag({g}); ST_HasZ({g}); ST_HasM({g}); ST_XMin({g}); ST_XMax({g}); ST_YMin({g}); ST_YMax({g});
ST_ZMin({g}); ST_ZMax({g}); ST_MMin({g}); ST_MMax({g}); Box2D({g}); Box3D({g}); ST_Hilbert({g}); ST_MemSize({g});
ST_IsEmpty({g}); ST_IsClosed({g}); ST_IsValid({g}); ST_IsSimple({g}); ST_IsCollection({g}); ST_IsPolygonCW({g});
ST_IsPolygonCCW({g}); ST_MinimumClearance({g})"""
SHAPED = """
ST_Centroid({g}); ST_Envelope({g}); ST_ConvexHull({g}); ST_Normalize({g}); ST_Reverse({g}); ST_FlipCoordinates({g});
ST_Force2D({g}); ST_Force3DZ({g}, 1); ST_Force3DM({g}, 1); ST_Force4D({g}, 1, 2); ST_ForceCollection({g});
ST_ForcePolygonCW({g}); ST_Multi({g}); ST_Points({g}); ST_PointOnSurface({g}); ST_StartPoint({g}); ST_EndPoint({g});
ST_PointN({g}, 2); ST_GeometryN({g}, 1); ST_OrientedEnvelope({g}); ST_Translate({g}, 1, 2); ST_Translate({g}, 1, 2, 3);
ST_Scale({g}, 2, 3); ST_Affine({g}, 1, 2, 3, 4, 5, 6); ST_RotateZ({g}, 1); ST_SwapOrdinates({g}, 'xy');
ST_SnapToGrid({g}, 0.5); ST_Simplify({g}, 0.5); ST_SimplifyVW({g}, 0.5); ST_SimplifyPreserveTopology({g}, 0.5);
ST_Segmentize({g}, 1); ST_ChaikinSmoothing({g}); ST_RemoveRepeatedPoints({g}, 0.5); ST_QuantizeCoordinates({g}, 3);
ST_ReducePrecision({g}, 0.5); ST_Buffer({g}, 1); ST_Buffer({g}, -0.2); ST_MinimumBoundingCircle({g}); ST_SetSRID({g}, 4326);
ST_ClipByBox2D({g}, 'BOX(-5 -5, 5 5)'::box2d); ST_CollectionExtract({g}); ST_CollectionHomogenize({g}); ST_Expand({g}, 1);
ST_Transform(ST_SetSRID({g}, 4326), 3857); ST_ShiftLongitude({g}); ST_UnaryUnion({g}); ST_MakeValid({g})"""
OWN = {
    "point": """ST_X({g}); ST_Y({g}); ST_Z({g}); ST_M({g}); ST_GeoHash({g}); ST_Azimuth({g}, 'POINT(1 1)');
        ST_Project({g}, 1, 2); ST_AsKML(ST_SetSRID({g}, 4326)); ST_AsGML({g}); ST_AsX3D({g}); ST_QuadKey({g}, 5);
        ST_WrapX({g}, 0, 60); ST_GeometricMedian({g}); vertex_extract({g}, 'x'); vertex_extract({g}, 'y');
        vertex_extract({g}, 'z'); vertex_extract({g}, 'm')""",
    "line": """ST_LineInterpolatePoint({g}, 0.3); ST_LineSubstring({g}, 0.2, 0.7); ST_LineLocatePoint({g}, 'POINT(1 1)');
        ST_LineInterpolatePoints({g}, 0.3); ST_IsRing({g}); ST_Boundary({g}); ST_OffsetCurve({g}, 0.5); ST_LineMerge({g});
        ST_AsEncodedPolyline(ST_SetSRID({g}, 4326)); ST_AddMeasure({g}, 1, 2); ST_LineExtend({g}, 1); ST_AsGML({g});
        ST_AsX3D({g}); ST_FrechetDistance({g}, 'LINESTRING(0 0, 5 5)'); ST_Node({g}); ST_Polygonize(ARRAY[{g}])""",
    "polygon": """ST_ExteriorRing({g}); ST_InteriorRingN({g}, 1); ST_Boundary({g}); ST_AsMARC21(ST_SetSRID({g}, 4326));
        ST_AsGML({g}); ST_AsKML(ST_SetSRID({g}, 4326)); ST_AsX3D({g}); ST_MaximumInscribedCircle({g});
        ST_TriangulatePolygon({g}); ST_ConcaveHull({g}, 0.5); ST_ForceRHR({g})""",
    "points": """ST_Boundary({g}); ST_LineFromMultiPoint({g}); ST_AsGML({g}); ST_AsX3D({g}); ST_MinimumBoundingRadius({g});
        ST_ConcaveHull({g}, 0.5); ST_VoronoiLines({g}); ST_DelaunayTriangles({g}); ST_GeometricMedian({g})""",
    "lines": """ST_Boundary({g}); ST_LineMerge({g}); ST_AsGML({g}); ST_AsX3D({g}); ST_Polygonize(ARRAY[{g}]); ST_BuildArea({g});
        ST_Node({g})""",
    "polygons": """ST_Boundary({g}); ST_AsGML({g}); ST_AsX3D({g}); ST_AsKML(ST_SetSRID({g}, 4326)); ST_TriangulatePolygon({g})""",
}
PAIRS = """
ST_Distance({g}, {o}); ST_Distance({o}, {g}); ST_MaxDistance({g}, {o}); ST_3DDistance({g}, {o}); ST_3DMaxDistance({g}, {o});
ST_HausdorffDistance({g}, {o}); ST_DWithin({g}, {o}, 3); ST_DFullyWithin({g}, {o}, 30); ST_3DDWithin({g}, {o}, 3);
ST_Intersects({g}, {o}); ST_Intersects({o}, {g}); ST_3DIntersects({g}, {o}); ST_Contains({g}, {o}); ST_Contains({o}, {g});
ST_Within({g}, {o}); ST_Covers({g}, {o}); ST_Covers({o}, {g}); ST_CoveredBy({g}, {o}); ST_Touches({g}, {o});
ST_Crosses({g}, {o}); ST_Overlaps({g}, {o}); ST_Equals({g}, {o}); ST_Disjoint({g}, {o}); ST_Relate({g}, {o});
ST_Relate({o}, {g}); ST_Relate({g}, {o}, 'T********'); ST_ContainsProperly({g}, {o}); ST_OrderingEquals({g}, {o});
ST_ClosestPoint({g}, {o}); ST_ClosestPoint({o}, {g}); ST_ShortestLine({g}, {o}); ST_LongestLine({g}, {o});
ST_3DClosestPoint({g}, {o}); ST_3DShortestLine({g}, {o}); ST_Intersection({g}, {o}); ST_Difference({g}, {o});
ST_Difference({o}, {g}); ST_Union({g}, {o}); ST_SymDifference({g}, {o}); ST_Snap({g}, {o}, 1); ST_Intersects_Extent({g}, {o});
{g} && {o}; {g} &< {o}; {g} &> {o}; {g} << {o}; {g} >> {o}; {g} &<| {o}; {g} |&> {o}; {g} <<| {o}; {g} |>> {o}; {g} ~ {o};
{g} @ {o}; {g} ~= {o}; {g} &&& {o}; {g} <-> {o}; {g} <#> {o}; {g} <<->> {o}; {g} = {o}; {g} < {o}; {g} >= {o}"""
OTHERS = {
    "an area": "'POLYGON((-10 -8, 12 -9, 9 14, 0 3, -11 10, -10 -8), (-3 -3, -3 -2, -2 -2, -2 -3, -3 -3))'::geometry",
    "a line": "'LINESTRING Z (-20 -20 1, 0 5 2, 3 -7 3, 25 25 4)'::geometry",
    "a point": "'POINT(3 -4)'::geometry",
    "nothing": "'POINT EMPTY'::geometry",
}


def listed(functions):
    return [" ".join(function.split()) for function in functions.split(";")]


def check(table, functions, other="", where=""):
    functions = listed(functions)
    for start in range(0, len(functions), 12):
        some = functions[start:start + 12]
        names = [function.format(g="shape", o="other").replace("'", "") for function in some]
        counts = ", ".join(
            f"count(*) FILTER (WHERE ({function.format(g='g', o=other)}) IS DISTINCT FROM "
            f"({function.format(g='same', o=other)})) AS \"{name}\"" for function, name in zip(some, names))
        t.expect(f"SELECT {counts} FROM (SELECT g, ST_GeomFromEWKB(ST_AsEWKB(g)) AS same FROM {table}{where}) s",
                 names, [[0] * len(some)])


tables = {}


def table(name, kind, axes, shape, rows=150):
    tables[name] = (kind, axes)
    t.statement(f"CREATE TABLE {name} AS SELECT i AS id, {shape} AS g FROM generate_series(1, {rows}) i")


t.statement("SET GLOBAL geometry_minimum_shredding_size = 0")
for kind, shape in SHAPES.items():
    for axes, lifted in AXES.items():
        long = kind in ("point", "line") and axes in ("xy", "xyzm")
        table(f"{kind}_{axes}", kind, axes, lifted.format(shape), 2300 if long else 150)
table("points_or_nothing", "point", "xy", f"CASE i % 5 WHEN 0 THEN NULL WHEN 1 THEN 'POINT EMPTY'::geometry ELSE {PLACE} END")
table("lines_or_nothing", "", "xyz", "CASE i % 5 WHEN 0 THEN NULL WHEN 1 THEN 'LINESTRING Z EMPTY'::geometry ELSE "
      f"{AXES['xyz'].format(SHAPES['line'])} END")
table("one_or_many", "", "xy", f"CASE WHEN i % 4 = 0 THEN {SHAPES['polygons']} WHEN i % 7 = 0 THEN 'MULTIPOLYGON EMPTY'::geometry "
      f"ELSE {SHAPES['polygon']} END")
table("all_types", "", "xy", "CASE i % 8 " + " ".join(
    f"WHEN {n} THEN {AXES[list(AXES)[n % 4]].format(shape)}" for n, shape in enumerate(SHAPES.values())) +
    f" WHEN 6 THEN ST_Collect({PLACE}, {DISK}) END", 300)
t.statement("CHECKPOINT")

for name, (kind, axes) in tables.items():
    t.section(f"{name}: one shape.")
    check(name, TEXTS + ";" + NUMBERS + ";" + SHAPED + (";" + OWN[kind] if kind else ""))
    check(name, TEXTS + ";" + NUMBERS, where=" WHERE id % 3 = 1")
for name, (kind, axes) in tables.items():
    if axes not in ("xy", "xyz"):
        continue
    for title, other in OTHERS.items():
        t.section(f"{name}: with {title}.")
        check(name, PAIRS, other)

t.write()
