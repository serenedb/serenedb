#!/usr/bin/env python3
"""Generate the table of coordinate reference systems from PROJ.

Writes third_party/proj-cmake/iresearch/utils/geo/coordinate_systems.gen.inc,
which iresearch/utils/geo/coordinate_system.cpp includes: every system of the
EPSG and ESRI registries with its datum, ellipsoid, projection, axes, units and
area of use, and the shifts between each datum and WGS 84.

The definitions come from PROJ's database. Which shifts a datum has, and in
which order PROJ tries them, comes from its tool projinfo, asked with the
database alone, so that no shift depends on a grid file that we don't have.
Both are built from the release PROJ_VERSION, once, into
~/.cache/serenedb-proj/<version>, which takes a C and a C++ compiler, CMake and
Ninja.
"""

import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import generated_from

PROJ_VERSION = "9.9.0"
SQLITE_VERSION = "3550000"
SOURCES = (
    (f"https://download.osgeo.org/proj/proj-{PROJ_VERSION}.tar.gz",
     "791a0610547eeabb17006cfd49cdbd2034f3240f47ed5e88a1031811f4e2bcf3"),
    (f"https://www.sqlite.org/2026/sqlite-amalgamation-{SQLITE_VERSION}.zip",
     "c3408626159420e3096ff78825648787eb92e3e1250ecbae1ea096cfeb1fd782"),
)
PROJ = os.path.join(os.path.expanduser("~"), ".cache", "serenedb-proj", PROJ_VERSION)

OUTPUT = os.path.join(generated_from.ROOT, "third_party", "proj-cmake", "iresearch", "utils", "geo",
                      "coordinate_systems.gen.inc")

AUTHORITIES = ("EPSG", "ESRI")
WGS84 = "EPSG:4326"
ARC_SECOND = math.pi / 180 / 3600
NO_MERIDIAN = 999
PREFERRED_SHIFTS = ("GDA94 to WGS 84 (1)", "GDA2020 to WGS 84 (2)")

METHODS = {
    "Sinusoidal": 1, "Mollweide": 2, "Eckert I": 3, "Eckert II": 4, "Eckert III": 5, "Eckert IV": 6, "Eckert V": 7,
    "Eckert VI": 8, "Winkel I": 9, "Winkel II": 10, "Winkel Tripel": 11, "Aitoff": 12, "Hammer_Aitoff": 13,
    "Robinson": 14, "Natural Earth": 15, "Natural Earth II": 16, "Patterson": 17, "Times": 18,
    "Gall Stereographic": 19, "Miller Cylindrical": 20, "Compact Miller": 21, "Van Der Grinten": 22,
    "Loximuthal": 23, "Craster Parabolic": 24, "Quartic Authalic": 25, "Flat Polar Quartic": 26, "Wagner IV": 27,
    "Wagner V": 28, "Wagner VII": 29, "Interrupted Goode Homolosine": 30, "Interrupted Goode Homolosine Ocean": 31,
    "Gnomonic": 32, "Stereographic": 33, "Orthographic (Spherical)": 34, "Two Point Equidistant": 35,
    "Geostationary Satellite (Sweep Y)": 36, "Hotine Oblique Mercator Two Point Natural Origin": 37,
    "Peirce Quincuncial (Square)": 38, "Peirce Quincuncial (Diamond)": 39, "Adams_Square_II": 40,
    "Tobler_Cylindrical_I": 41, "Tobler_Cylindrical_II": 42, "Berghaus_Star": 43, "Fuller": 44, "Cube": 45,
}
SAME_METHOD = {9823: 1029, 9842: 1028, 9841: 9804}

WITH_ABSENT = {1028: (8823, 8801, 8802, 8806, 8807), 1029: (8823, 8801, 8802, 8806, 8807)}
SAME_PARAMETER = {(1028, 8822): 8802}

PARAMETERS = {
    "Latitude of 1st point": 1, "Longitude of 1st point": 2, "Latitude of 2nd point": 3, "Longitude of 2nd point": 4,
    "Satellite Height": 5, "False_Easting": 8806, "False_Northing": 8807, "Central_Meridian": 8802,
    "Scale_Factor": 8805, "Azimuth": 8813, "Longitude_Of_Center": 8802, "Latitude_Of_Center": 8801,
    "XY_Plane_Rotation": 6, "Latitude_Of_Origin": 8801, "Option": 7,
}


ENSEMBLE = " ensemble"
REPLACED_DATUMS = {("EPSG", "6747"): ("EPSG", "1421")}


def folded(name):
    name = name.removeprefix("D_").removesuffix(ENSEMBLE)
    return "".join(letter for letter in name.lower() if letter == "+" or (letter.isascii() and letter.isalnum()))


def shortest(value):
    text = repr(float(value))
    return text[:-2] if text.endswith(".0") else text


class Names:
    def __init__(self):
        self.names = {}

    def add(self, name):
        self.names[name or ""] = None
        return name or ""

    def layout(self):
        lines, offset = [], 0
        kept = {}
        for name in sorted(self.names, key=lambda name: name.encode()[::-1], reverse=True):
            data = name.encode()
            if len(data) > 255:
                raise ValueError(f"the name is too long: {name}")
            longer = kept.get("last")
            if longer is not None and longer[0].endswith(data):
                self.names[name] = (longer[1] + len(longer[0]) - len(data), len(data))
                continue
            self.names[name] = (offset, len(data))
            kept["last"] = (data, offset)
            lines.append(name)
            offset += len(data)
        return lines

    def __getitem__(self, name):
        offset, size = self.names[name or ""]
        return f"{{{offset}, {size}}}"


class Table:
    def __init__(self):
        self.rows = []
        self.index = {}

    def add(self, row):
        if row not in self.index:
            self.index[row] = len(self.rows)
            self.rows.append(row)
        return self.index[row]


def rows(db, query, *arguments):
    cursor = db.execute(query, arguments)
    names = [column[0] for column in cursor.description]
    return [{name: str(value) if name.endswith("code") and value is not None else value
             for name, value in zip(names, row)} for row in cursor]


def by_id(db, table):
    return {(row["auth_name"], row["code"]): row for row in rows(db, f"SELECT * FROM {table}")}


def sexagesimal(value):
    sign = -1 if value < 0 else 1
    degrees, _, rest = f"{abs(value):.10f}".partition(".")
    minutes, seconds = rest[:2], rest[2:]
    return sign * (int(degrees) + int(minutes) / 60 + int(seconds) / 10 ** (len(seconds) - 2) / 3600)


def unpack(url, sha256, directory):
    print(f"downloading {url}")
    with urllib.request.urlopen(url) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise SystemExit(f"{url} isn't the file this script was written for")
    archive = os.path.join(directory, os.path.basename(url))
    with open(archive, "wb") as handle:
        handle.write(data)
    shutil.unpack_archive(archive, directory)
    return archive.removesuffix(".zip").removesuffix(".tar.gz")


def build_proj():
    if os.path.exists(PROJ):
        return
    os.makedirs(os.path.dirname(PROJ), exist_ok=True)
    with tempfile.TemporaryDirectory(dir=os.path.dirname(PROJ)) as directory:
        proj, sqlite = (unpack(url, sha256, directory) for url, sha256 in SOURCES)
        made = os.path.join(directory, "made")
        os.mkdir(made)

        def run(*command):
            subprocess.run(command, check=True, cwd=sqlite)

        cc = os.environ.get("CC", "cc")
        run(cc, "-O2", "-c", "sqlite3.c")
        run("ar", "rcs", "libsqlite3.a", "sqlite3.o")
        run(cc, "shell.c", "sqlite3.o", "-o", "sqlite3", "-lm", "-ldl", "-lpthread")
        run("cmake", "-G", "Ninja", "-S", proj, "-B", "proj", "-DCMAKE_BUILD_TYPE=Release", "-DBUILD_SHARED_LIBS=OFF",
            "-DBUILD_TESTING=OFF", "-DBUILD_APPS=OFF", "-DBUILD_PROJINFO=ON", "-DENABLE_TIFF=OFF", "-DENABLE_CURL=OFF",
            f"-DEXE_SQLITE3={sqlite}/sqlite3",
            f"-DSQLite3_INCLUDE_DIR={sqlite}", f"-DSQLite3_LIBRARY={sqlite}/libsqlite3.a")
        run("cmake", "--build", "proj", "--target", "projinfo", "generate_proj_db")
        for name in ("bin/projinfo", "data/proj.db"):
            shutil.copy(os.path.join(sqlite, "proj", name), made)
        os.rename(made, PROJ)


def projinfo(*arguments):
    result = subprocess.run([os.path.join(PROJ, "projinfo"), *arguments, "-o", "PROJJSON"],
                            env={**os.environ, "PROJ_DATA": PROJ}, capture_output=True, text=True)
    if result.returncode != 0:
        raise SystemExit(f"projinfo {' '.join(arguments)}: {result.stderr.strip()}")
    decoder = json.JSONDecoder()
    found, at = [], 0
    text = "\n" + result.stdout
    while (at := text.find("\n{", at)) >= 0:
        value, at = decoder.raw_decode(text, at + 1)
        found.append(value)
    return found


def definition_of(name):
    found = projinfo(name)
    if len(found) != 1:
        raise SystemExit(f"projinfo has no definition of {name}")
    return found[0]


def shifts_of(name):
    found = projinfo("-s", name, "-t", WGS84, "--spatial-test", "intersects", "--grid-check", "discard_missing")
    return [shift for shift in found if "Ballpark" not in shift["name"]]


def multiply(a, b):
    return [[sum(a[i][k] * b[k][j] for k in range(3)) for j in range(3)] for i in range(3)]


def solve(matrix, right):
    size = len(right)
    a = [row[:] + [value] for row, value in zip(matrix, right)]
    for i in range(size):
        pivot = max(range(i, size), key=lambda row: abs(a[row][i]))
        a[i], a[pivot] = a[pivot], a[i]
        for row in range(size):
            if row != i:
                factor = a[row][i] / a[i][i]
                a[row] = [x - factor * y for x, y in zip(a[row], a[i])]
    return [a[i][size] / a[i][i] for i in range(size)]


class Spheroid:
    def __init__(self, ellipsoid):
        def metres(value):
            return value["value"] * value["unit"]["conversion_factor"] if isinstance(value, dict) else value

        self.a = metres(ellipsoid.get("semi_major_axis", ellipsoid.get("radius")))
        if "semi_minor_axis" in ellipsoid:
            self.f = 1 - metres(ellipsoid["semi_minor_axis"]) / self.a
        else:
            self.f = 1 / ellipsoid["inverse_flattening"] if ellipsoid.get("inverse_flattening") else 0
        self.e2 = self.f * (2 - self.f)

    def is_like(self, other):
        return abs(self.a - other.a) < 1 and abs(self.f - other.f) < 1e-10

    def place(self, longitude, latitude):
        sin = math.sin(latitude)
        radius = self.a / math.sqrt(1 - self.e2 * sin * sin)
        return [radius * math.cos(latitude) * math.cos(longitude), radius * math.cos(latitude) * math.sin(longitude),
                radius * (1 - self.e2) * sin]

    def angles(self, place):
        x, y, z = place
        flat = math.hypot(x, y)
        latitude = math.atan2(z, flat * (1 - self.e2))
        for _ in range(20):
            sin = math.sin(latitude)
            radius = self.a / math.sqrt(1 - self.e2 * sin * sin)
            latitude = math.atan2(z + self.e2 * radius * sin, flat)
        return math.atan2(y, x), latitude


class Helmert:
    def __init__(self, values, is_inverse=False):
        self.values = tuple(values)
        self.is_inverse = is_inverse

    def move(self, place):
        tx, ty, tz, rx, ry, rz, ppm = self.values
        rx, ry, rz = (angle * ARC_SECOND for angle in (rx, ry, rz))
        size = 1 + ppm * 1e-6
        x, y, z = place
        if self.is_inverse:
            x, y, z = ((value - shift) / size for value, shift in zip(place, (tx, ty, tz)))
            return [x + rz * y - ry * z, -rz * x + y + rx * z, ry * x - rx * y + z]
        return [tx + size * (x - rz * y + ry * z), ty + size * (rz * x + y - rx * z), tz + size * (-ry * x + rx * y + z)]


def helmert_of(step):
    name = step["method"]["name"]
    is_inverse = name.startswith("Inverse of ")
    name = name.removeprefix("Inverse of ")
    values = {}
    for parameter in step["parameters"]:
        unit = parameter.get("unit", "unity")
        factor = {"metre": 1, "unity": 1, "degree": math.pi / 180}[unit] if isinstance(unit, str) else unit[
            "conversion_factor"]
        values[parameter["name"]] = parameter["value"] * factor
    moves = [values.get(f"{axis}-axis translation", 0) for axis in "XYZ"]
    turns = [values.get(f"{axis}-axis rotation", 0) / ARC_SECOND for axis in "XYZ"]
    ppm = values.get("Scale difference", 0) * 1e6
    if "Coordinate Frame" in name or "(CF " in name:
        turns = [-turn for turn in turns]
    if name.startswith("Molodensky-Badekas"):
        pivot = [values[f"Ordinate {at} of evaluation point"] for at in (1, 2, 3)]
        moved = Helmert([0, 0, 0, *turns, ppm]).move(pivot)
        moves = [move + place - turned for move, place, turned in zip(moves, pivot, moved)]
    elif not name.startswith(("Geocentric translations", "Position Vector", "Coordinate Frame", "Time-")):
        return None
    if "full matrix" in name:
        return None
    return Helmert([round(value, 9) + 0.0 for value in (*moves, *turns, ppm)], is_inverse)


def full_matrix(step):
    values = {parameter["name"]: parameter["value"] * parameter["unit"]["conversion_factor"]
              if isinstance(parameter["unit"], dict) else parameter["value"] for parameter in step["parameters"]}
    x, y, z = (values[f"{axis}-axis rotation"] for axis in "XYZ")
    turn_x = [[1, 0, 0], [0, math.cos(x), math.sin(x)], [0, -math.sin(x), math.cos(x)]]
    turn_y = [[math.cos(y), 0, -math.sin(y)], [0, 1, 0], [math.sin(y), 0, math.cos(y)]]
    turn_z = [[math.cos(z), math.sin(z), 0], [-math.sin(z), math.cos(z), 0], [0, 0, 1]]
    matrix = multiply(multiply(turn_z, turn_y), turn_x)
    size = 1 + values.get("Scale difference", 0)
    moves = [values[f"{axis}-axis translation"] for axis in "XYZ"]
    return lambda place: [
        move + size * sum(row[k] * place[k] for k in range(3)) for move, row in zip(moves, matrix)]


def in_radians(value):
    return value["value"] * value["unit"]["conversion_factor"] if isinstance(value, dict) else math.radians(value)


def meridian_of(crs):
    datum = crs.get("datum") or crs["datum_ensemble"]
    return in_radians(datum["prime_meridian"]["longitude"]) if "prime_meridian" in datum else 0


def rotation_of(step):
    parameter = step["parameters"][0]
    unit = parameter["unit"]
    turn = in_radians(parameter["value"] if isinstance(unit, str) else parameter)
    extra = turn - meridian_of(step["source_crs"]) + meridian_of(step["target_crs"])
    return extra if abs(extra) > 1e-9 else 0


def spheroid_of(crs):
    datum = crs.get("datum") or crs["datum_ensemble"]
    return Spheroid(datum["ellipsoid"])


def moves(step):
    name = step["method"]["name"]
    if name == "Longitude rotation":
        return rotation_of(step) != 0
    if name in ("Axis Order Reversal (2D)", "Geographic/geocentric conversions", "Geographic3D offsets"):
        return False
    known = helmert_of(step)
    is_flat = spheroid_of(step["source_crs"]).is_like(spheroid_of(step["target_crs"]))
    return known is None or any(known.values) or not is_flat


class Shifts:
    def __init__(self):
        self.table = Table()
        self.lists = {}
        self.rows = []
        self.worst = (0, "")

    def of(self, name, found, is_wgs84_like):
        distinct = {}
        for shift in sorted(found, key=self.rank):
            values, is_inverse, *rest = self.shift(name, shift)
            distinct.setdefault((values, is_inverse, rest[-1]), (values, is_inverse, *rest))
        shifts = tuple(distinct.values())
        if is_wgs84_like and all(not any(shift[0]) for shift in shifts):
            return 0, 0
        if shifts not in self.lists:
            self.lists[shifts] = len(self.rows)
            self.rows.extend(shifts)
        return self.lists[shifts], len(shifts)

    def shift(self, name, shift):
        steps = shift["steps"] if "steps" in shift else [shift]
        box = shift.get("bbox") or {"west_longitude": -180, "south_latitude": -90, "east_longitude": 180,
                                    "north_latitude": 90}
        area = tuple(round(box[side] * 100) for side in
                     ("west_longitude", "south_latitude", "east_longitude", "north_latitude"))
        moving = [step for step in steps if moves(step)]
        if not moving:
            values, is_inverse = (0,) * 7, False
        elif len(moving) == 1 and (known := helmert_of(moving[0])):
            values, is_inverse = known.values, known.is_inverse
        else:
            values, is_inverse = self.fit(f"{name}: {shift['name']}", area, moving), False
        accuracy = float(shift.get("accuracy", -1))
        return values, is_inverse, accuracy, self.size(shift, area), "- offshore" in shift.get("area", ""), area

    @staticmethod
    def rank(shift):
        accuracy = float(shift.get("accuracy", -1))
        name = shift["name"]
        return accuracy < 0, accuracy, len(shift.get("steps", [shift])), len(name), [-ord(letter) for letter in name]

    @staticmethod
    def size(shift, area):
        if shift["name"] in PREFERRED_SHIFTS:
            return 0
        if shift.get("area", "unknown") == "unknown":
            return 100
        west, south, east, north = (math.radians(side / 100) for side in area)
        return round((east - west + (2 * math.pi if west > east else 0)) * (math.sin(north) - math.sin(south)), 6)

    def fit(self, name, area, steps):
        west, south, east, north = (side / 100 for side in area)
        if east < west:
            east += 360
        first, last = spheroid_of(steps[0]["source_crs"]), spheroid_of(steps[-1]["target_crs"])
        matrix = [[0.0] * 7 for _ in range(7)]
        right = [0.0] * 7
        pairs = []
        cells = 6
        for i in range(cells + 1):
            for j in range(cells + 1):
                longitude = math.radians(west + (east - west) * i / cells)
                latitude = math.radians(max(-89.9, min(89.9, south + (north - south) * j / cells)))
                angles = longitude, latitude
                for step in steps:
                    source, target = spheroid_of(step["source_crs"]), spheroid_of(step["target_crs"])
                    known = helmert_of(step)
                    if known:
                        angles = target.angles(known.move(source.place(*angles)))
                    elif "full matrix" in step["method"]["name"]:
                        angles = target.angles(full_matrix(step)(source.place(*angles)))
                    elif step["method"]["name"] == "Longitude rotation":
                        angles = angles[0] + rotation_of(step), angles[1]
                    elif step["method"]["name"].endswith("Geographic2D offsets"):
                        sign = -1 if step["method"]["name"].startswith("Inverse") else 1
                        offsets = {p["name"]: sign * p["value"] * (
                            p["unit"]["conversion_factor"] if isinstance(p["unit"], dict) else math.pi / 180)
                            for p in step["parameters"]}
                        angles = (angles[0] + offsets["Longitude offset"], angles[1] + offsets["Latitude offset"])
                    else:
                        raise SystemExit(f"{name}: what is {step['method']['name']}?")
                pairs.append((first.place(longitude, latitude), last.place(*angles), angles))
        for (x, y, z), moved, (longitude, latitude) in pairs:
            sin, cos = math.sin(longitude), math.cos(longitude)
            up, flat = math.sin(latitude), math.cos(latitude)
            missing = moved[0] - x, moved[1] - y, moved[2] - z
            effects = [1, 0, 0, 0, z, -y, x], [0, 1, 0, -z, 0, x, y], [0, 0, 1, y, -x, 0, z]
            for along in (-sin, cos, 0), (-up * cos, -up * sin, flat):
                scaled = [sum(part * effect[k] for part, effect in zip(along, effects)) / (1 if k < 3 else 6.4e6)
                          for k in range(7)]
                value = sum(part * move for part, move in zip(along, missing))
                for a in range(7):
                    right[a] += scaled[a] * value
                    for b in range(7):
                        matrix[a][b] += scaled[a] * scaled[b]
        for k in range(7):
            matrix[k][k] += 1e-7
        found = solve(matrix, right)
        values = [round(value, 5) + 0.0 for value in found[:3]]
        values += [round(value / 6.4e6 / ARC_SECOND, 8) + 0.0 for value in found[3:6]]
        values.append(round(found[6] / 6.4e6 * 1e6, 7) + 0.0)
        fitted = Helmert(values)
        worst = 0
        for place, moved, target in pairs:
            source = last.angles(fitted.move(place))
            worst = max(worst, math.dist(last.place(*source), moved))
        self.worst = max(self.worst, (worst, name))
        return tuple(values)


DIRECTIONS = {
    "north": "North", "south": "South", "east": "East", "west": "West", "up": "Up", "down": "Down",
    "geocentricX": "GeocentricX", "geocentricY": "GeocentricY", "geocentricZ": "GeocentricZ",
}


class Generator:
    def __init__(self):
        self.db = sqlite3.connect(f"file:{PROJ}/proj.db?mode=ro", uri=True)
        self.names = Names()
        self.units, self.ellipsoids, self.meridians = Table(), Table(), Table()
        self.datums, self.members, self.axes = Table(), [], Table()
        self.known_datums = {}
        self.same_datums = {}
        self.areas, self.values, self.conversions = Table(), Table(), Table()
        self.verticals = Table()
        self.shifts = Shifts()
        self.methods = {}
        self.unit_rows = by_id(self.db, "unit_of_measure")
        self.ellipsoid_rows = by_id(self.db, "ellipsoid")
        self.bodies = by_id(self.db, "celestial_body")
        self.meridian_rows = by_id(self.db, "prime_meridian")
        self.datum_rows = by_id(self.db, "geodetic_datum")
        self.extent_rows = by_id(self.db, "extent")
        self.conversion_rows = by_id(self.db, "conversion_table")
        self.method_names = {number: name for name, number in METHODS.items()}
        self.method_names |= {int(row["code"]): row["name"] for row in rows(
            self.db, "SELECT * FROM conversion_method WHERE auth_name = 'EPSG'")}
        self.parameter_names = {number: name for name, number in PARAMETERS.items() if number < 8000}
        self.parameter_names |= {int(row["code"]): row["name"] for row in rows(
            self.db, "SELECT * FROM conversion_param WHERE auth_name = 'EPSG'")}
        self.axis_rows = {}
        for row in rows(self.db, "SELECT * FROM axis ORDER BY coordinate_system_order"):
            self.axis_rows.setdefault((row["coordinate_system_auth_name"], row["coordinate_system_code"]),
                                      []).append(row)
        self.extents = {}
        for row in rows(self.db, "SELECT * FROM usage ORDER BY auth_name, CAST(code AS INTEGER)"):
            self.extents.setdefault((row["object_table_name"], row["object_auth_name"], row["object_code"]),
                                    (row["extent_auth_name"], row["extent_code"]))
        self.metadata = dict(self.db.execute("SELECT key, value FROM metadata").fetchall())

    def unit(self, authority, code):
        row = self.unit_rows[(authority, code)]
        return self.units.add((int(code), self.names.add(row["name"]), row["conv_factor"]))

    def named_unit(self, unit):
        if isinstance(unit, str):
            code = {"degree": "9102", "metre": "9001", "unity": "9201"}[unit]
            return self.unit("EPSG", code)
        for (authority, code), row in self.unit_rows.items():
            if authority == "EPSG" and row["name"].lower() == unit["name"].lower().replace("meter", "metre"):
                return self.unit(authority, code)
        return self.units.add((0, self.names.add(unit["name"]), unit["conversion_factor"]))

    def ellipsoid(self, authority, code):
        row = self.ellipsoid_rows[(authority, code)]
        unit = self.unit_rows[(row["uom_auth_name"], row["uom_code"])]["conv_factor"]
        radius = row["semi_major_axis"] * unit
        minor = (row["semi_minor_axis"] or 0) * unit
        inverse = row["inv_flattening"] or 0
        if minor and minor != radius and not inverse:
            inverse = radius / (radius - minor)
        else:
            minor = 0
        body = self.bodies[(row["celestial_body_auth_name"], row["celestial_body_code"])]["name"]
        return self.ellipsoids.add((self.number(code), self.names.add(row["name"]), radius, inverse, minor,
                                    self.names.add(body), authority == "ESRI"))

    def meridian(self, authority, code):
        row = self.meridian_rows[(authority, code)]
        is_sexagesimal = row["uom_code"] == "9110"
        value = sexagesimal(row["longitude"]) if is_sexagesimal else row["longitude"]
        return self.meridians.add((self.number(code), self.names.add(row["name"]), value,
                                   self.unit("EPSG", "9102" if is_sexagesimal else row["uom_code"])))

    @staticmethod
    def number(code):
        return int(re.match(r"\d+", code)[0])

    def datum(self, authority, code):
        row = self.datum_rows[(authority, code)]
        members = tuple((int(m["member_code"]),
                         self.names.add(self.datum_rows[(m["member_auth_name"], m["member_code"])]["name"]))
                        for m in rows(self.db, "SELECT * FROM geodetic_datum_ensemble_member WHERE ensemble_auth_name = ?"
                                      " AND ensemble_code = ? ORDER BY sequence", authority, code))
        first = 0
        if members:
            for at in range(len(self.members) - len(members) + 1):
                if tuple(self.members[at:at + len(members)]) == members:
                    first = at
                    break
            else:
                first = len(self.members)
                self.members.extend(members)
        accuracy = row["ensemble_accuracy"] if members else 0
        index = self.datums.add((self.number(code), self.names.add(row["name"]),
                                 self.ellipsoid(row["ellipsoid_auth_name"], row["ellipsoid_code"]),
                                 self.meridian(row["prime_meridian_auth_name"], row["prime_meridian_code"]),
                                 len(members), first, accuracy, row["frame_reference_epoch"] or 0,
                                 authority == "ESRI"))
        self.known_datums[(authority, code)] = index
        return index

    def datum_names(self):
        candidates = {}

        def add(name, rank, index):
            named = candidates.setdefault(folded(name), {})
            if index not in named or named[index][0] > rank:
                named[index] = (rank, name)

        for key, index in self.known_datums.items():
            row = self.datum_rows[key]
            add(row["name"], 3 if key[0] == "ESRI" else 1 if row["deprecated"] else 0, index)
        for row in rows(self.db, "SELECT * FROM alias_name WHERE table_name = 'geodetic_datum'"):
            key = row["auth_name"], row["code"]
            if key in self.known_datums:
                is_ensemble = self.datum_rows[key]["name"].endswith(ENSEMBLE)
                add(row["alt_name"], 2 if row["source"] == "ESRI" else 4 if is_ensemble else 5,
                    self.known_datums[key])
        parts = [((row["member_auth_name"], row["member_code"]), (row["ensemble_auth_name"], row["ensemble_code"]))
                 for row in rows(self.db, "SELECT * FROM geodetic_datum_ensemble_member")]
        for part, whole in [*parts, *REPLACED_DATUMS.items()]:
            if whole in self.known_datums and part not in self.known_datums:
                add(self.datum_rows[part]["name"], 6, self.known_datums[whole])
                for alias in rows(self.db, "SELECT alt_name FROM alias_name WHERE table_name = 'geodetic_datum'"
                                  " AND auth_name = ? AND code = ?", *part):
                    add(alias["alt_name"], 6, self.known_datums[whole])
        found = []
        for key, named in sorted(candidates.items()):
            figures = {}
            for index, (rank, name) in named.items():
                figures.setdefault(self.datums.rows[index][2], []).append((rank, index, name))
            for figure, rivals in figures.items():
                ranks = [rank for rank, _, _ in rivals]
                clear = [rival for rival in sorted(rivals) if ranks.count(rival[0]) == 1]
                if key and clear:
                    rank, index, name = clear[0]
                    found.append((key, rank, self.names.add(name), index))
                    self.same_datums[(key, figure)] = index
        return [(name, index) for _, _, name, index in sorted(found)]

    def twin_names(self, projected, geodetic):
        twins = {}
        for srid, name, base, conversion, axes, _, is_esri, is_old in projected:
            _, _, method, angle, length, first = self.conversions.rows[conversion]
            turn, metre = (self.units.rows[unit][2] for unit in (angle, length))
            values = tuple(round(value, 6) if not math.isnan(value) else None for value in self.values.rows[first])
            way = tuple((direction, self.units.rows[unit][2]) for _, _, direction, _, unit in self.axes.rows[axes])
            _, base_name, datum, *_ = geodetic[base]
            frame = "ETRS89" if base_name.startswith("ETRS89") else datum
            twins.setdefault((frame, method, turn, metre, values, way), []).append((srid, is_esri))
        twins = {srid for named in twins.values() if len(named) > 1 for srid, is_esri in named if not is_esri}
        old = {srid for srid, *_, is_old in projected if is_old}
        aliases = [(int(row["code"]), row["alt_name"]) for row in rows(
            self.db, "SELECT * FROM alias_name WHERE table_name = 'projected_crs' AND source = 'ESRI'"
            " AND auth_name = 'EPSG'")]
        found = {}
        for srid, name in sorted(aliases, key=lambda alias: (alias[0] in old, alias)):
            if srid in twins:
                found.setdefault(folded(name), (name, srid))
        return [(self.names.add(name), srid) for _, (name, srid) in sorted(found.items())]

    def axis_set(self, axes):
        return self.axes.add(tuple(axes))

    def coordinate_system(self, authority, code):
        axes = []
        for row in self.axis_rows[(authority, code)]:
            direction, meridian = row["orientation"], NO_MERIDIAN
            along = re.fullmatch(r"(North|South) along (\d+)°([EW])", direction)
            if along:
                direction = along[1].lower()
                meridian = int(along[2]) * (1 if along[3] == "E" else -1)
            axes.append((self.names.add(row["name"]), self.names.add(row["abbrev"]), DIRECTIONS[direction], meridian,
                         self.unit(row["uom_auth_name"], row["uom_code"])))
        return self.axis_set(axes)

    def described_axes(self, system):
        axes = []
        for axis in system["axis"]:
            meridian = axis["meridian"]["longitude"] if "meridian" in axis else NO_MERIDIAN
            axes.append((self.names.add(axis["name"]), self.names.add(axis["abbreviation"]),
                         DIRECTIONS[axis["direction"]], int(meridian), self.named_unit(axis["unit"])))
        return self.axis_set(axes)

    def area(self, table, authority, code):
        extent = self.extents.get((table, authority, code))
        row = self.extent_rows.get(extent) if extent else None
        sides = [row[side] for side in ("west_lon", "south_lat", "east_lon", "north_lat")] if row else []
        if not sides or None in sides:
            sides = [-180, -90, 180, 90]
        return self.areas.add(tuple(round(side * 100) for side in sides))

    def conversion(self, code, name, method, parameters):
        method = SAME_METHOD.get(method, method)
        angle = length = None
        values = {}
        for number, value, kind, unit in parameters:
            if kind == "angle":
                if angle not in (None, unit):
                    raise SystemExit(f"{name} mixes units of angles")
                angle = unit
            elif kind == "length":
                if length not in (None, unit):
                    raise SystemExit(f"{name} mixes units of lengths")
                length = unit
            else:
                value *= self.units.rows[unit][2]
            values[SAME_PARAMETER.get((method, number), number)] = float(value)
        order = self.methods.setdefault(method, WITH_ABSENT.get(method, tuple(values)))
        if set(values) != set(order) and method not in WITH_ABSENT:
            raise SystemExit(f"{name} has other parameters than the systems before it")
        first = self.values.add(tuple(values.get(number, math.nan) for number in order))
        degree = self.unit("EPSG", "9102")
        metre = self.unit("EPSG", "9001")
        return self.conversions.add((code, self.names.add(name), method, degree if angle is None else angle,
                                     metre if length is None else length, first))

    def known_conversion(self, authority, code, system):
        row = self.conversion_rows[(authority, code)]
        name = system if row["name"] == "unnamed" else row["name"]
        parameters = []
        for at in range(1, 8):
            number = row[f"param{at}_code"]
            if number is None:
                continue
            value, unit = row[f"param{at}_value"], row[f"param{at}_uom_code"]
            if unit == "9110":
                value, unit = sexagesimal(value), "9102"
            parameters.append((int(number), value, self.unit_rows[("EPSG", unit)]["type"], self.unit("EPSG", unit)))
        return self.conversion(self.number(code), name, int(row["method_code"]), parameters)

    def described_conversion(self, conversion):
        method = conversion["method"]
        number = method["id"]["code"] if "id" in method else METHODS[method["name"]]
        self.method_names.setdefault(number, method["name"])
        parameters = []
        for parameter in conversion["parameters"]:
            known = parameter["id"]["code"] if "id" in parameter else PARAMETERS[parameter["name"]]
            self.parameter_names.setdefault(known, parameter["name"])
            unit = parameter["unit"]
            kind = {"degree": "angle", "metre": "length", "unity": "scale", "AngularUnit": "angle",
                    "LinearUnit": "length", "ScaleUnit": "scale", "Unit": "scale"}[
                        unit if isinstance(unit, str) else unit["type"]]
            parameters.append((known, parameter["value"], kind, self.named_unit(unit)))
        return self.conversion(0, conversion["name"], number, parameters)

    def generate(self):
        geodetic = {}
        marks = ", ".join("?" * len(AUTHORITIES))
        systems = rows(self.db, f"SELECT * FROM geodetic_crs WHERE auth_name IN ({marks}) AND NOT (auth_name = 'ESRI'"
                       " AND code IN (SELECT code FROM projected_crs WHERE auth_name = 'EPSG'))", *AUTHORITIES)
        flat = [row for row in systems if row["type"] == "geographic 2D"]
        with ThreadPoolExecutor(32) as pool:
            found = dict(zip(((row["auth_name"], row["code"]) for row in flat), pool.map(
                lambda row: shifts_of(f"{row['auth_name']}:{row['code']}"), flat)))
        of_datum = {}
        greenwich = {(row["source_crs_auth_name"], row["source_crs_code"]):
                     (row["target_crs_auth_name"], row["target_crs_code"]) for row in rows(
                         self.db, "SELECT * FROM other_transformation WHERE method_auth_name = 'EPSG' AND"
                         " method_code = 9601 AND NOT deprecated")}
        for row in flat:
            key = row["auth_name"], row["code"]
            if found[key]:
                found[key] = found[key] + [{**shift, "accuracy": -1} for shift in found.get(greenwich.get(key), ())]
            datum = self.datum_rows[(row["datum_auth_name"], row["datum_code"])]
            _, _, radius, inverse, *_ = self.ellipsoids.rows[
                self.ellipsoid(datum["ellipsoid_auth_name"], datum["ellipsoid_code"])]
            is_wgs84_like = abs(radius - 6378137) < 1 and abs(inverse - 298.257223563) < 1e-5
            shifts = self.shifts.of(f"{key[0]}:{key[1]}", found[key], is_wgs84_like)
            if not row["deprecated"] or (row["datum_auth_name"], row["datum_code"]) not in of_datum:
                of_datum[(row["datum_auth_name"], row["datum_code"])] = shifts
            geodetic[key] = (row, shifts)
        for row in systems:
            if row["type"] != "geographic 2D":
                geodetic[(row["auth_name"], row["code"])] = (
                    row, of_datum.get((row["datum_auth_name"], row["datum_code"]), (0, 0)))

        self.geodetic_order = sorted(geodetic, key=lambda key: (int(key[1]), key[0]))
        self.geodetic_index = {key: at for at, key in enumerate(self.geodetic_order)}
        geodetic_rows = []
        for key in self.geodetic_order:
            row, (first, count) = geodetic[key]
            geodetic_rows.append((
                int(row["code"]), self.names.add(row["name"]),
                self.datum(row["datum_auth_name"], row["datum_code"]),
                self.coordinate_system(row["coordinate_system_auth_name"], row["coordinate_system_code"]),
                self.area("geodetic_crs", *key), first, count, key[0] == "ESRI", bool(row["deprecated"])))
        datum_names = self.datum_names()
        self.share_shifts(geodetic, geodetic_rows)

        described = [row for row in rows(self.db, "SELECT * FROM projected_crs WHERE text_definition IS NOT NULL"
                                         f" AND auth_name IN ({marks})", *AUTHORITIES)]
        with ThreadPoolExecutor(32) as pool:
            definitions = dict(zip(((row["auth_name"], row["code"]) for row in described), pool.map(
                lambda row: definition_of(f"{row['auth_name']}:{row['code']}"), described)))
        projected_rows = []
        for row in rows(self.db, f"SELECT * FROM projected_crs WHERE auth_name IN ({marks})"
                        " ORDER BY CAST(code AS INTEGER), auth_name", *AUTHORITIES):
            key = row["auth_name"], row["code"]
            definition = definitions.get(key)
            if definition:
                conversion = self.described_conversion(definition["conversion"])
                axes = self.described_axes(definition["coordinate_system"])
            else:
                conversion = self.known_conversion(row["conversion_auth_name"], row["conversion_code"], row["name"])
                axes = self.coordinate_system(row["coordinate_system_auth_name"], row["coordinate_system_code"])
            projected_rows.append((
                int(row["code"]), self.names.add(row["name"]),
                self.geodetic_index[(row["geodetic_crs_auth_name"], row["geodetic_crs_code"])], conversion, axes,
                self.area("projected_crs", *key), key[0] == "ESRI", bool(row["deprecated"])))

        vertical = by_id(self.db, "vertical_crs")
        datums = by_id(self.db, "vertical_datum")
        compound_rows = []
        for row in rows(self.db, f"SELECT * FROM compound_crs WHERE auth_name IN ({marks})"
                        " ORDER BY CAST(code AS INTEGER)", *AUTHORITIES):
            up = vertical[(row["vertical_crs_auth_name"], row["vertical_crs_code"])]
            datum = datums[(up["datum_auth_name"], up["datum_code"])]
            index = self.verticals.add((
                int(up["code"]), self.names.add(up["name"]), int(up["datum_code"]), self.names.add(datum["name"]),
                self.coordinate_system(up["coordinate_system_auth_name"], up["coordinate_system_code"])))
            compound_rows.append((int(row["code"]), self.names.add(row["name"]), int(row["horiz_crs_code"]), index,
                                  self.area("compound_crs", row["auth_name"], row["code"]), bool(row["deprecated"])))
        return self.text(geodetic_rows, projected_rows, compound_rows, datum_names)

    def share_shifts(self, geodetic, geodetic_rows):
        """PROJ knows no shift for a datum of ESRI that EPSG has under the same name: take EPSG's."""
        shifts_of_datum = {}
        for _, _, datum, _, _, first, count, _, _ in sorted(geodetic_rows, key=lambda row: row[-1]):
            if count:
                shifts_of_datum.setdefault(datum, (first, count))
        for at, key in enumerate(self.geodetic_order):
            _, _, datum, _, _, _, count, is_esri, _ = geodetic_rows[at]
            row = geodetic[key][0]
            name = folded(self.datum_rows[(row["datum_auth_name"], row["datum_code"])]["name"])
            twin = self.same_datums.get((name, self.datums.rows[datum][2]))
            if is_esri and not count and twin in shifts_of_datum:
                geodetic_rows[at] = (*geodetic_rows[at][:5], *shifts_of_datum[twin], *geodetic_rows[at][7:])

    def text(self, geodetic, projected, compound, datum_names):
        methods = sorted(self.methods)
        parameters = sorted({number for order in self.methods.values() for number in order})
        for number in methods:
            self.names.add(self.method_names[number])
        for number in parameters:
            self.names.add(self.parameter_names[number])
        twin_names = self.twin_names(projected, geodetic)
        pieces = self.names.layout()
        names = self.names
        out = []

        def table(kind, name, lines):
            out.append(f"inline constexpr {kind} {name}[] = {{")
            out.extend(f"  {{{line}}}," for line in lines)
            out.append("};\n")

        def flag(value):
            return "true" if value else "false"

        out.append("inline constexpr char kNames[] =")
        for piece in pieces:
            quoted = piece.replace("\\", "\\\\").replace('"', '\\"')
            out.append(f'  "{quoted}"')
        out[-1] += ";\n"
        table("UnitRow", "kUnits", (f"{code}, {names[name]}, {shortest(factor or 0)}"
                                    for code, name, factor in self.units.rows))
        table("EllipsoidRow", "kEllipsoids", (
            f"{code}, {names[name]}, {shortest(radius)}, {shortest(inverse)}, {shortest(minor)}, {names[body]}, "
            f"{flag(is_esri)}" for code, name, radius, inverse, minor, body, is_esri in self.ellipsoids.rows))
        table("MeridianRow", "kMeridians", (f"{code}, {names[name]}, {shortest(value)}, {unit}"
                                            for code, name, value, unit in self.meridians.rows))
        table("MemberRow", "kMembers", (f"{code}, {names[name]}" for code, name in self.members))
        table("DatumRow", "kDatums", (
            f"{code}, {names[name]}, {ellipsoid}, {meridian}, {members}, {first}, {shortest(accuracy)}, "
            f"{shortest(epoch)}, {flag(is_esri)}"
            for code, name, ellipsoid, meridian, members, first, accuracy, epoch, is_esri in self.datums.rows))
        table("DatumNameRow", "kDatumNames", (f"{names[name]}, {datum}" for name, datum in datum_names))
        starts, axis_rows = [], []
        for axes in self.axes.rows:
            starts.append(f"{len(axis_rows)}, {len(axes)}")
            axis_rows.extend(axes)
        table("AxisRow", "kAxes", (
            f"{names[name]}, {names[short]}, AxisDirection::{direction}, {unit}, {meridian}"
            for name, short, direction, meridian, unit in axis_rows))
        table("AxesRow", "kAxisSets", starts)
        table("AreaRow", "kAreas", (", ".join(map(str, area)) for area in self.areas.rows))
        starts, values = {}, []
        for at, row in enumerate(self.values.rows):
            starts[at] = len(values)
            values.extend(row)
        out.append("inline constexpr double kValues[] = {")
        out.extend(f"  {'kAbsent' if math.isnan(value) else shortest(value)}," for value in values)
        out.append("};\n")
        starts_of_methods, orders = [], []
        for number in methods:
            order = self.methods[number]
            starts_of_methods.append(f"{number}, {names[self.method_names[number]]}, {len(orders)}, {len(order)}")
            orders.extend(order)
        table("ParameterRow", "kParameters", (f"{number}, {names[self.parameter_names[number]]}"
                                              for number in parameters))
        out.append("inline constexpr uint8_t kMethodParameters[] = {")
        out.extend(f"  {parameters.index(number)}," for number in orders)
        out.append("};\n")
        table("MethodRow", "kMethods", starts_of_methods)
        table("DatumShift", "kShifts", (
            f"{{{', '.join(shortest(value) for value in values)}}}, {shortest(accuracy)}, {shortest(size)}, "
            f"{{{', '.join(map(str, area))}}}, {flag(is_inverse)}, {flag(is_offshore)}"
            for values, is_inverse, accuracy, size, is_offshore, area in self.shifts.rows))
        table("ConversionRow", "kConversions", (
            f"{code}, {names[name]}, {methods.index(method)}, {angle}, {length}, {starts[first]}"
            for code, name, method, angle, length, first in self.conversions.rows))
        table("GeodeticRow", "kGeodetics", (
            f"{code}, {names[name]}, {datum}, {axes}, {area}, {first}, {count}, {flag(is_esri)}, {flag(is_old)}"
            for code, name, datum, axes, area, first, count, is_esri, is_old in geodetic))
        table("ProjectedRow", "kProjecteds", (
            f"{code}, {names[name]}, {base}, {conversion}, {axes}, {area}, {flag(is_esri)}, {flag(is_old)}"
            for code, name, base, conversion, axes, area, is_esri, is_old in projected))
        table("TwinRow", "kTwins", (f"{names[name]}, {srid}" for name, srid in twin_names))
        table("VerticalRow", "kVerticals", (
            f"{code}, {names[name]}, {datum_code}, {names[datum]}, {axes}"
            for code, name, datum_code, datum, axes in self.verticals.rows))
        table("CompoundRow", "kCompounds", (
            f"{code}, {names[name]}, {horizontal}, {vertical}, {area}, {flag(is_old)}"
            for code, name, horizontal, vertical, area, is_old in compound))
        print(f"{len(geodetic)} geodetic, {len(projected)} projected and {len(compound)} compound systems, "
              f"{len(self.shifts.rows)} shifts, the worst fit is {self.shifts.worst[0]:.3f} m off "
              f"({self.shifts.worst[1]})")
        return "\n".join(out).rstrip("\n") + "\n"


def main():
    build_proj()
    text = Generator().generate()
    os.makedirs(os.path.dirname(OUTPUT), exist_ok=True)
    with open(OUTPUT, "w", encoding="utf-8") as handle:
        handle.write(text)
    generated_from.record(__file__)


if __name__ == "__main__":
    main()
