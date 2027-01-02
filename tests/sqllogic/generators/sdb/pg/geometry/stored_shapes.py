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
ON_GLOBE = """
ST_Length({g}::geography); ST_Length({g}::geography, false); ST_Perimeter({g}::geography); ST_Perimeter({g}::geography, false);
ST_Area({g}::geography); ST_Area({g}::geography, false); ST_Distance({g}::geography, 'POINT(1 1)'::geography)"""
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
MORE = """
ST_Simplify({g}, 10, true); ST_SimplifyVW({g}, 100); ST_SetEffectiveArea({g}, 1, 1); ST_SimplifyPolygonHull({g}, 0.5);
ST_SimplifyPolygonHull({g}, 0.5, false); ST_SimplifyPreserveTopology({g}, 10); ST_FilterByM({g}, 1, 2); ST_LocateBetween({g}, 1, 3);
ST_LocateBetween({g}, 1, 3, 0.5); ST_LocateAlong({g}, 2); ST_LocateBetweenElevations({g}, 1, 2); ST_ChaikinSmoothing({g}, 2, true);
ST_ReducePrecision({g}, 5); ST_SnapToGrid({g}, 5); ST_MakeValid({g}, 'method=structure');
ST_MakeValid({g}, 'method=structure keepcollapsed=false'); ST_CollectionExtract({g}, 1); ST_CollectionExtract({g}, 2);
ST_CollectionExtract({g}, 3); ST_AsMVTGeom({g}, 'BOX(0 0, 8 8)'::box2d); ST_AsMVTGeom({g}, 'BOX(1 1, 3 3)'::box2d, 16, 0);
ST_AsMVTGeom({g}, 'BOX(0 0, 1000 1000)'::box2d, 16, 0); ST_Buffer({g}, 1, 'endcap=flat join=mitre'); ST_Buffer({g}, 1, 'side=left');
ST_Buffer({g}, 1, 'side=right'); ST_Buffer({g}, 0); ST_ConcaveHull({g}, 0, true); ST_DelaunayTriangles({g}, 5);
ST_DelaunayTriangles({g}, 0, 1); ST_VoronoiPolygons({g}); ST_VoronoiLines({g}); ST_MinimumClearanceLine({g}); ST_UnaryUnion({g}, 1);
ST_WrapX({g}, 1, 5); ST_RemovePoint({g}, 0); ST_AddPoint({g}, 'POINT(7 7)', 1); ST_SetPoint({g}, -1, 'POINT(7 7)');
ST_LineSubstring({g}, 0, 0); ST_LineSubstring({g}, 0, 1); ST_LineExtend({g}, 1, 1); ST_MakePolygon({g}); ST_ForceSFS({g});
ST_Rotate({g}, 1, 'POINT(1 1)'); ST_RotateX({g}, 1); ST_Boundary({g}); ST_OffsetCurve({g}, 0.5); ST_Node({g}); ST_LineMerge({g});
ST_ExteriorRing({g}); ST_InteriorRingN({g}, 1); ST_Polygonize(ARRAY[{g}]); ST_BuildArea({g}); ST_TriangulatePolygon({g});
ST_GeometricMedian({g}); ST_ConcaveHull({g}, 0.5); ST_AddMeasure({g}, 0, 1); ST_LineInterpolatePoints({g}, 0.3);
ST_GeomFromGeoJSON(ST_AsGeoJSON({g})); ST_GeomFromTWKB(ST_AsTWKB({g})); ST_GeomFromGML(ST_AsGML({g}));
ST_Buffer({g}::geography, 1000)::geometry; ST_Segmentize({g}::geography, 100000)::geometry; ST_Centroid({g}::geography)::geometry"""
MADE = """
ST_Intersection({g}, {o}); ST_Difference({g}, {o}); ST_Difference({o}, {g}); ST_Union({g}, {o}); ST_SymDifference({g}, {o});
ST_Union({g}, {o}, 0.5); ST_Snap({g}, {o}, 1); ST_Split({g}, {o}); ST_SharedPaths({g}, {o}); ST_Collect({g}, {o});
ST_ClosestPoint({g}, {o}); ST_ShortestLine({g}, {o}); ST_LongestLine({g}, {o}); ST_3DShortestLine({g}, {o}); ST_ClipByBox2D({g}, {o}::box2d);
ST_Intersection({g}::geography, {o}::geography)::geometry; ST_VoronoiPolygons({g}, 0, {o})"""
PARTIAL = """
ST_NPoints({g}); ST_NumPoints({g}); ST_NumGeometries({g}); ST_NRings({g}); ST_NumInteriorRings({g}); ST_GeometryType({g});
GeometryType({g}); ST_Dimension({g}); ST_NDims({g}); ST_CoordDim({g}); ST_Zmflag({g}); ST_HasZ({g}); ST_HasM({g});
ST_IsCollection({g}); ST_IsEmpty({g}); ST_MemSize({g}); {g} IS NULL; ST_XMin({g}); ST_XMax({g}); ST_YMin({g}); ST_YMax({g});
ST_ZMin({g}); ST_ZMax({g}); ST_MMin({g}); ST_MMax({g}); ST_Area({g}); ST_Length({g}); ST_Perimeter({g}); ST_3DLength({g});
ST_3DPerimeter({g}); Box2D({g}); Box3D({g}); ST_Envelope({g}); ST_IsValid({g}); ST_IsValidReason({g}); ST_IsSimple({g});
ST_GeoHash({g}); ST_Hilbert({g}); ST_AsMVTGeom({g}, 'BOX(-30 -30, 30 30)'::box2d); ST_XMax({g}) + ST_YMin({g})"""
PARTIAL_POINTS = """
ST_X({g}); ST_Y({g}); ST_Z({g}); ST_M({g}); ST_QuadKey({g}, 5); ST_Azimuth({g}, 'POINT(1 1)'); ST_PointInsideCircle({g}, 1, 1, 9);
ST_X({g}) + ST_M({g})"""
PARTIAL_PAIRS = """
ST_Distance({g}, {o}); ST_MaxDistance({o}, {g}); ST_DWithin({g}, {o}, 3); ST_Intersects({g}, {o}); ST_Disjoint({o}, {g});
ST_Contains({g}, {o}); ST_Within({g}, {o}); ST_Covers({o}, {g}); ST_Touches({g}, {o}); ST_Crosses({g}, {o}); ST_Overlaps({g}, {o});
ST_Equals({g}, {o}); ST_Relate({g}, {o}); {g} && {o}; {o} && {g}; {g} << {o}; {g} |>> {o}; {g} ~ {o}; {g} @ {o}; {g} ~= {o};
{g} &&& {o}; {g} <#> {o}; {g} <-> {o}; {g} &/& {o}"""
ODD = [
    "POINT(1 2)",
    "POINT EMPTY",
    "POINT Z(1 2 3)",
    "POINT M(1 2 3)",
    "POINT ZM(1 2 3 4)",
    "POINT Z EMPTY",
    "MULTIPOINT(1 1)",
    "MULTIPOINT(1 1, 1 1, 2 2)",
    "MULTIPOINT EMPTY",
    "MULTIPOINT(EMPTY, 1 1)",
    "MULTIPOINT Z(1 1 1, 1 1 2)",
    "LINESTRING EMPTY",
    "LINESTRING(0 0, 0 0)",
    "LINESTRING(0 0, 0 0, 0 0)",
    "LINESTRING(0 0, 1 0, 0 0)",
    "LINESTRING(0 0, 1 1, 2 2, 1 1)",
    "LINESTRING(0 0, 4 0, 4 4, 0 4, 0 0)",
    "LINESTRING(0 0, 4 4, 4 0, 0 4, 0 0)",
    "LINESTRING(0 0, 4 4, 4 0, 0 4)",
    "LINESTRING Z(0 0 1, 0 0 2, 3 3 NaN, 5 0 1)",
    "LINESTRING M(0 0 1, 3 3 1, 5 0 9)",
    "LINESTRING ZM(0 0 1 5, 2 0 1 7, 2 0 1 7, 5 0 9 NaN)",
    "LINESTRING(0 0, NaN NaN, 1 1)",
    "LINESTRING(0 0, 10 0, 0 0.001)",
    "MULTILINESTRING EMPTY",
    "MULTILINESTRING(EMPTY, (0 0, 1 1))",
    "MULTILINESTRING((0 0, 1 1), (1 1, 2 2), (2 2, 2 3))",
    "MULTILINESTRING((0 0, 2 0), (1 -1, 1 1), (0 0, 2 0))",
    "MULTILINESTRING Z((0 0 1, 1 1 2), (5 5 NaN, 6 6 1))",
    "MULTILINESTRING((0 0, 0 0), (3 3, 3 3))",
    "POLYGON EMPTY",
    "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))",
    "POLYGON((0 0, 0 4, 4 4, 4 0, 0 0))",
    "POLYGON((0 0, 1 1, 2 2, 0 0))",
    "POLYGON((1 1, 1 1, 1 1, 1 1))",
    "POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))",
    "POLYGON((0 0, 9 0, 9 9, 0 9, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1), (4 4, 4 5, 5 5, 5 4, 4 4))",
    "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (5 0, 7 3, 3 3, 5 0))",
    "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (0 5, 5 10, 10 5, 5 0, 0 5))",
    "POLYGON((0 0, 4 0, 4 4, 2 2, 4 4, 0 4, 0 0))",
    "POLYGON((0 0, 0 0, 4 0, 4 0, 4 4, 0 4, 0 4, 0 0))",
    "POLYGON Z((0 0 1, 4 0 2, 4 4 3, 0 4 NaN, 0 0 1))",
    "POLYGON ZM((0 0 1 1, 4 0 2 2, 4 4 3 3, 0 0 1 1))",
    "POLYGON((0 0, 9 0, 9 9, 0 9, 0 0), (20 20, 21 20, 21 21, 20 20))",
    "POLYGON((0 0, 1 0, 1 0, 0 0), (3 3, 4 3, 4 4, 3 3))",
    "MULTIPOLYGON EMPTY",
    "MULTIPOLYGON(EMPTY, ((0 0, 1 0, 1 1, 0 0)))",
    "MULTIPOLYGON(((0 0, 1 0, 1 1, 0 0)), ((1 0, 2 0, 2 1, 1 0)))",
    "MULTIPOLYGON(((0 0, 4 0, 4 4, 0 4, 0 0)), ((2 2, 6 2, 6 6, 2 6, 2 2)))",
    "MULTIPOLYGON(((0 0, 9 0, 9 9, 0 9, 0 0), (1 1, 8 1, 8 8, 1 8, 1 1)), ((3 3, 5 3, 5 5, 3 3)))",
    "MULTIPOLYGON Z(((0 0 1, 1 0 1, 1 1 1, 0 0 1)), ((5 5 2, 6 5 2, 6 6 2, 5 5 2)))",
    "GEOMETRYCOLLECTION EMPTY",
    "GEOMETRYCOLLECTION(POINT EMPTY, LINESTRING EMPTY)",
    "GEOMETRYCOLLECTION(POINT(1 1), LINESTRING(0 0, 2 2), POLYGON((0 0, 4 0, 4 4, 0 4, 0 0)))",
    "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 1)), MULTIPOINT(2 2, 3 3))",
    "GEOMETRYCOLLECTION(POLYGON((0 0, 4 0, 4 4, 0 4, 0 0)), POLYGON((2 2, 6 2, 6 6, 2 6, 2 2)))",
    "GEOMETRYCOLLECTION Z(POINT Z(1 1 1), LINESTRING Z(0 0 0, 5 5 5))",
]
OTHERS = {
    "an area": "'POLYGON((-10 -8, 12 -9, 9 14, 0 3, -11 10, -10 -8), (-3 -3, -3 -2, -2 -2, -2 -3, -3 -3))'::geometry",
    "a line": "'LINESTRING Z (-20 -20 1, 0 5 2, 3 -7 3, 25 25 4)'::geometry",
    "a point": "'POINT(3 -4)'::geometry",
    "nothing": "'POINT EMPTY'::geometry",
}


def listed(functions):
    return [" ".join(function.split()) for function in functions.split(";")]


def expect_none(functions, condition, source):
    functions = listed(functions)
    for start in range(0, len(functions), 12):
        some = functions[start:start + 12]
        names = [function.format(g="shape", o="other").replace("'", "") for function in some]
        counts = ", ".join(f"count(*) FILTER (WHERE {condition(function)}) AS \"{name}\"" for function, name in zip(some, names))
        t.expect(f"SELECT {counts} FROM {source}", names, [[0] * len(some)])


def check(table, functions, other="", where=""):
    expect_none(functions, lambda function: f"({function.format(g='g', o=other)}) IS DISTINCT FROM "
                                            f"({function.format(g='same', o=other)})",
                f"(SELECT g, ST_GeomFromEWKB(ST_AsEWKB(g)) AS same FROM {table}{where}) s")


def check_alone(table, functions, other="", where="", tried=False):
    call = "TRY({})" if tried else "{}"
    functions = listed(functions)
    for start in range(0, len(functions), 12):
        some = functions[start:start + 12]
        names = [function.format(g="shape", o="other").replace("'", "") for function in some]
        counts = ",\n    ".join(
            f"(SELECT count(*) FROM (SELECT id, ({call.format(function.format(g='g', o=other))})::text FROM {table}{where} "
            f"EXCEPT SELECT id, ({call.format(function.format(g='ST_GeomFromEWKB(b)', o=other))})::text FROM {table}_bytes) d) AS \"{name}\""
            for function, name in zip(some, names))
        t.expect(f"SELECT {counts}", names, [[0] * len(some)])


def check_odd(functions):
    expect_none(functions, lambda function: f"TRY({function.format(g='g', o='o')}) IS DISTINCT FROM "
                                            f"TRY({function.format(g='same', o='same_other')})",
                "(SELECT g, encode(ST_AsEWKB(g), 'hex')::geometry AS same, o, encode(ST_AsEWKB(o), 'hex')::geometry AS same_other "
                "FROM odd_pairs) s" if "{o}" in functions else
                "(SELECT g, encode(ST_AsEWKB(g), 'hex')::geometry AS same FROM odd) s")


def check_readable(functions):
    def broken(function):
        made = f"TRY({function.format(g='g', o='o')})"
        return f"{made} IS DISTINCT FROM TRY(ST_GeomFromEWKB(ST_AsEWKB({made})))"
    expect_none(functions, broken, "odd_pairs" if "{o}" in functions else "odd")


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
t.statement("CREATE TABLE odd AS SELECT i AS id, shape::geometry AS g FROM (VALUES " +
            ", ".join(f"({i}, '{shape}')" for i, shape in enumerate(ODD)) + ") v(i, shape)")
t.statement("CREATE TABLE odd_pairs AS SELECT a.g, b.g AS o FROM odd a, odd b WHERE (a.id * 7 + b.id * 3) % 5 = 0")
t.statement("CHECKPOINT")

for name, (kind, axes) in tables.items():
    t.section(f"{name}: one shape.")
    check(name, TEXTS + ";" + NUMBERS + ";" + ON_GLOBE + ";" + SHAPED + (";" + OWN[kind] if kind else ""))
    check(name, TEXTS + ";" + NUMBERS + ";" + ON_GLOBE, where=" WHERE id % 3 = 1")
for name, (kind, axes) in tables.items():
    if axes not in ("xy", "xyz"):
        continue
    for title, other in OTHERS.items():
        t.section(f"{name}: with {title}.")
        check(name, PAIRS, other)

for name in [*tables, "odd"]:
    t.statement(f"CREATE TABLE {name}_bytes AS SELECT id, ST_AsEWKB(g) AS b FROM {name}")
t.section("One function alone reads only the axes it needs.")
for name, (kind, axes) in tables.items():
    functions = PARTIAL + (";" + PARTIAL_POINTS if kind == "point" else "")
    check_alone(name, functions)
    check_alone(name, functions, where=" WHERE id % 40 = 3")
    check_alone(name, PARTIAL_PAIRS, OTHERS["an area"])
check_alone("odd", PARTIAL, tried=True)
check_alone("odd", PARTIAL_PAIRS, OTHERS["an area"], tried=True)
for name in tables:
    names = ["count", "extent", "solid"]
    t.expect(f"""SELECT (SELECT count(g) FROM {name}) = (SELECT count(b) FROM {name}_bytes) AS count,
    (SELECT ST_Extent(g) FROM {name})::text IS NOT DISTINCT FROM (SELECT ST_Extent(ST_GeomFromEWKB(b)) FROM {name}_bytes)::text AS extent,
    (SELECT ST_3DExtent(g) FROM {name})::text IS NOT DISTINCT FROM (SELECT ST_3DExtent(ST_GeomFromEWKB(b)) FROM {name}_bytes)::text AS solid""",
             names, [["t"] * 3])

t.section("Rows an index finds lie in many row groups, each with shapes of its own.")
t.statement("""CREATE TABLE spread (id INT, g GEOMETRY) WITH (row_group_size = 2048, compaction_interval = 0)""")
t.statement(f"""INSERT INTO spread SELECT i, CASE i // 2048 WHEN 0 THEN {SHAPES['point']} WHEN 1 THEN {AXES['xyz'].format(SHAPES['point'])}
    WHEN 2 THEN {SHAPES['line']} WHEN 3 THEN {AXES['xyzm'].format(SHAPES['polygon'])} WHEN 4 THEN {SHAPES['polygons']}
    ELSE CASE i % 3 WHEN 0 THEN {AXES['xym'].format(SHAPES['point'])} WHEN 1 THEN {SHAPES['line']} END END
    FROM generate_series(0, 6 * 2048 - 1) i""")
t.statement("CREATE INDEX spread_id ON spread USING inverted (id) INCLUDE (g)")
t.statement("CREATE TABLE spread_bytes AS SELECT id, ST_AsEWKB(g) AS b FROM spread WHERE id % 97 = 5")
t.statement("CHECKPOINT")
for source in ("spread", "spread_id"):
    found = "(" + ", ".join(str(i) for i in range(5, 6 * 2048, 97)) + ")"
    functions = listed(PARTIAL)
    for start in range(0, len(functions), 12):
        some = functions[start:start + 12]
        names = [function.format(g="shape").replace("'", "") for function in some]
        counts = ",\n    ".join(
            f"(SELECT count(*) FROM (SELECT id, ({function.format(g='g')})::text FROM {source} WHERE id IN {found} "
            f"EXCEPT SELECT id, ({function.format(g='ST_GeomFromEWKB(b)')})::text FROM spread_bytes) d) AS \"{name}\""
            for function, name in zip(some, names))
        t.expect(f"SELECT {counts}", names, [[0] * len(some)])

t.section("Odd shapes: empty parts, NaN, repeated vertices, rings without an inside, nested collections. Where a function "
          "fails, it fails for both.")
check_odd(TEXTS + ";" + NUMBERS + ";" + SHAPED + ";" + MORE + ";" + ";".join(OWN.values()))
check_odd(PAIRS + ";" + MADE)
t.section("Whatever a function makes of them is a shape that can be read again.")
check_readable(SHAPED + ";" + MORE)
check_readable(MADE)

t.write()
