#include "iresearch/json/json_geojson.hpp"

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/json/json_functions.hpp"

#include <cmath>
#include <limits>

namespace duckdb {

namespace {

//! Header of a single WKB geometry: the byte order byte plus the type/dimension word
struct WKBHeader {
	GeometryType type;
	bool has_z;
	bool has_m;
};

WKBHeader ReadHeader(WKBReader &reader) {
	const auto type = reader.ReadHeader();
	WKBHeader header;
	header.type = type.first;
	header.has_z = type.second == VertexType::XYZ || type.second == VertexType::XYZM;
	header.has_m = type.second == VertexType::XYM || type.second == VertexType::XYZM;
	return header;
}

void WriteHeader(WKBWriter &writer, const GeometryType type, const bool has_z) {
	writer.Write<uint8_t>(1);
	writer.Write<uint32_t>(static_cast<uint32_t>(type) + (has_z ? 1000 : 0));
}

//===--------------------------------------------------------------------===//
// GeoJSON type names
//===--------------------------------------------------------------------===//
const char *GeometryTypeToGeoJSONName(const GeometryType type) {
	switch (type) {
	case GeometryType::POINT:
		return "Point";
	case GeometryType::LINESTRING:
		return "LineString";
	case GeometryType::POLYGON:
		return "Polygon";
	case GeometryType::MULTIPOINT:
		return "MultiPoint";
	case GeometryType::MULTILINESTRING:
		return "MultiLineString";
	case GeometryType::MULTIPOLYGON:
		return "MultiPolygon";
	case GeometryType::GEOMETRYCOLLECTION:
		return "GeometryCollection";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION), ERR_MSG("Unsupported geometry type in WKB"));
	}
}

bool GeoJSONNameToGeometryType(const char *name, const size_t len, GeometryType &result) {
	for (idx_t i = 1; i <= 7; i++) {
		const auto candidate = static_cast<GeometryType>(i);
		const auto candidate_name = GeometryTypeToGeoJSONName(candidate);
		if (strlen(candidate_name) == len && memcmp(candidate_name, name, len) == 0) {
			result = candidate;
			return true;
		}
	}
	return false;
}

//===--------------------------------------------------------------------===//
// WKB -> GeoJSON
//===--------------------------------------------------------------------===//
struct Position {
	double x;
	double y;
	double z;
	//! An empty point is stored as all-NaN ordinates, and has no GeoJSON representation
	bool is_empty;
};

Position ReadPosition(WKBReader &reader, const WKBHeader &header) {
	Position result;
	result.x = reader.Read<double>();
	result.y = reader.Read<double>();
	result.z = header.has_z ? reader.Read<double>() : 0;
	if (header.has_m) {
		reader.Read<double>(); // GeoJSON has no M dimension
	}
	result.is_empty = std::isnan(result.x) && std::isnan(result.y);
	return result;
}

void WriteOrdinates(JSONStringWriter &writer, const Position &pos, const bool has_z) {
	writer.Double(pos.x);
	writer.Double(pos.y);
	if (has_z) {
		writer.Double(pos.z);
	}
}

void WritePositionArray(JSONStringWriter &writer, const Position &pos, const bool has_z) {
	writer.StartArray();
	WriteOrdinates(writer, pos, has_z);
	writer.EndArray();
}

//! Read a length-prefixed vertex run as an array of position arrays
void ReadVertexArray(WKBReader &reader, const WKBHeader &header, JSONStringWriter &writer) {
	const auto vert_count = reader.Read<uint32_t>();
	writer.StartArray();
	for (uint32_t i = 0; i < vert_count; i++) {
		WritePositionArray(writer, ReadPosition(reader, header), header.has_z);
	}
	writer.EndArray();
}

void ToGeoJSONRecursive(WKBReader &reader, JSONStringWriter &writer) {
	StackDepth::Check();

	const auto header = ReadHeader(reader);
	writer.StartObject();
	writer.Key("type");
	writer.String(GeometryTypeToGeoJSONName(header.type));

	if (header.type == GeometryType::GEOMETRYCOLLECTION) {
		writer.Key("geometries");
		writer.StartArray();
		const auto geom_count = reader.Read<uint32_t>();
		for (uint32_t i = 0; i < geom_count; i++) {
			ToGeoJSONRecursive(reader, writer);
		}
		writer.EndArray();
		writer.EndObject();
		return;
	}

	writer.Key("coordinates");
	switch (header.type) {
	case GeometryType::POINT: {
		const auto pos = ReadPosition(reader, header);
		writer.StartArray();
		if (!pos.is_empty) {
			WriteOrdinates(writer, pos, header.has_z);
		}
		writer.EndArray();
	} break;
	case GeometryType::LINESTRING:
		ReadVertexArray(reader, header, writer);
		break;
	case GeometryType::POLYGON: {
		const auto ring_count = reader.Read<uint32_t>();
		writer.StartArray();
		for (uint32_t i = 0; i < ring_count; i++) {
			ReadVertexArray(reader, header, writer);
		}
		writer.EndArray();
	} break;
	case GeometryType::MULTIPOINT: {
		// GeoJSON stores MultiPoint coordinates as a flat array of positions
		const auto part_count = reader.Read<uint32_t>();
		writer.StartArray();
		for (uint32_t i = 0; i < part_count; i++) {
			const auto part = ReadHeader(reader);
			const auto pos = ReadPosition(reader, part);
			if (!pos.is_empty) {
				WritePositionArray(writer, pos, part.has_z);
			}
		}
		writer.EndArray();
	} break;
	case GeometryType::MULTILINESTRING: {
		const auto part_count = reader.Read<uint32_t>();
		writer.StartArray();
		for (uint32_t i = 0; i < part_count; i++) {
			const auto part = ReadHeader(reader);
			ReadVertexArray(reader, part, writer);
		}
		writer.EndArray();
	} break;
	case GeometryType::MULTIPOLYGON: {
		const auto part_count = reader.Read<uint32_t>();
		writer.StartArray();
		for (uint32_t i = 0; i < part_count; i++) {
			const auto part = ReadHeader(reader);
			const auto ring_count = reader.Read<uint32_t>();
			writer.StartArray();
			for (uint32_t j = 0; j < ring_count; j++) {
				ReadVertexArray(reader, part, writer);
			}
			writer.EndArray();
		}
		writer.EndArray();
	} break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION), ERR_MSG("Unsupported geometry type in WKB"));
	}
	writer.EndObject();
}

//===--------------------------------------------------------------------===//
// GeoJSON -> WKB
//===--------------------------------------------------------------------===//
//! Whether any position in this coordinate tree carries a third ordinate
bool CoordinatesHaveZ(const JSONNode *coords) {
	StackDepth::Check();
	if (!coords || coords->type != JSONValueType::ARRAY) {
		return false;
	}
	for (auto &child : coords->Elements()) {
		if (child.IsNumber()) {
			// This array is a position rather than a nesting level
			return coords->size >= 3;
		}
		if (CoordinatesHaveZ(&child)) {
			return true;
		}
	}
	return false;
}

//! GeoJSON allows mixing 2D and 3D positions, but a geometry must have uniform dimensions, so a single
//! 3D position promotes the whole geometry to XYZ (missing ordinates are padded with 0)
bool GeometryHasZ(const JSONNode *val) {
	StackDepth::Check();
	if (val->type != JSONValueType::OBJECT) {
		return false;
	}
	auto geometries = val->Get("geometries");
	if (geometries && geometries->type == JSONValueType::ARRAY) {
		for (auto &child : geometries->Elements()) {
			if (GeometryHasZ(&child)) {
				return true;
			}
		}
		return false;
	}
	return CoordinatesHaveZ(val->Get("coordinates"));
}

void WritePosition(WKBWriter &writer, const JSONNode &pos, const bool has_z, const char *context) {
	if (pos.type != JSONValueType::ARRAY || pos.size < 2) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: ", context, " position must be an array of at least 2 numbers"));
	}
	const auto dims = has_z ? 3u : 2u;
	double ordinates[3] = {0, 0, 0};
	idx_t idx = 0;
	for (auto &child : pos.Elements()) {
		if (idx >= dims) {
			break;
		}
		if (!child.IsNumber()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: ", context, " position must contain only numbers"));
		}
		ordinates[idx++] = child.GetNumber();
	}
	writer.Write(ordinates[0]);
	writer.Write(ordinates[1]);
	if (has_z) {
		writer.Write(ordinates[2]);
	}
}

void WriteVertexArray(WKBWriter &writer, const JSONNode &arr, const bool has_z, const char *context) {
	if (arr.type != JSONValueType::ARRAY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: ", context, " coordinates are nested too shallowly"));
	}
	writer.Write<uint32_t>(arr.size);
	for (auto &child : arr.Elements()) {
		WritePosition(writer, child, has_z, context);
	}
}

void FromGeoJSONRecursive(const JSONNode &val, WKBWriter &writer, const bool has_z) {
	StackDepth::Check();
	if (val.type != JSONValueType::OBJECT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: geometry must be an object"));
	}
	auto type_val = val.Get("type");
	if (!type_val || type_val->type != JSONValueType::STRING) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: geometry is missing a \"type\" string"));
	}
	GeometryType type;
	if (!GeoJSONNameToGeometryType(type_val->str, type_val->size, type)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: unknown geometry type \"", type_val->GetString(), "\""));
	}
	const auto context = GeometryTypeToGeoJSONName(type);
	WriteHeader(writer, type, has_z);

	if (type == GeometryType::GEOMETRYCOLLECTION) {
		auto geometries = val.Get("geometries");
		if (!geometries || geometries->type != JSONValueType::ARRAY) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: GeometryCollection requires a \"geometries\" array"));
		}
		writer.Write<uint32_t>(geometries->size);
		for (auto &child : geometries->Elements()) {
			FromGeoJSONRecursive(child, writer, has_z);
		}
		return;
	}

	auto coords = val.Get("coordinates");
	if (!coords || coords->type != JSONValueType::ARRAY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: ", context, " requires a \"coordinates\" array"));
	}

	switch (type) {
	case GeometryType::POINT:
		if (coords->size == 0) {
			// An empty point is stored as all-NaN ordinates
			const auto nan = std::numeric_limits<double>::quiet_NaN();
			writer.Write(nan);
			writer.Write(nan);
			if (has_z) {
				writer.Write(nan);
			}
		} else {
			WritePosition(writer, *coords, has_z, context);
		}
		break;
	case GeometryType::LINESTRING:
		WriteVertexArray(writer, *coords, has_z, context);
		break;
	case GeometryType::POLYGON:
		writer.Write<uint32_t>(coords->size);
		for (auto &child : coords->Elements()) {
			WriteVertexArray(writer, child, has_z, context);
		}
		break;
	case GeometryType::MULTIPOINT:
		writer.Write<uint32_t>(coords->size);
		for (auto &child : coords->Elements()) {
			WriteHeader(writer, GeometryType::POINT, has_z);
			WritePosition(writer, child, has_z, context);
		}
		break;
	case GeometryType::MULTILINESTRING:
		writer.Write<uint32_t>(coords->size);
		for (auto &child : coords->Elements()) {
			WriteHeader(writer, GeometryType::LINESTRING, has_z);
			WriteVertexArray(writer, child, has_z, context);
		}
		break;
	case GeometryType::MULTIPOLYGON:
		writer.Write<uint32_t>(coords->size);
		for (auto &child : coords->Elements()) {
			WriteHeader(writer, GeometryType::POLYGON, has_z);
			if (child.type != JSONValueType::ARRAY) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: ", context, " coordinates are nested too shallowly"));
			}
			writer.Write<uint32_t>(child.size);
			for (auto &ring : child.Elements()) {
				WriteVertexArray(writer, ring, has_z, context);
			}
		}
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Invalid GeoJSON: unsupported geometry type \"", context, "\""));
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// Public interface
//===--------------------------------------------------------------------===//
void JSONGeometry::ToGeoJSON(const string_t &geometry, JSONStringWriter &writer) {
	WKBReader reader(geometry.GetData(), static_cast<uint32_t>(geometry.GetSize()));
	ToGeoJSONRecursive(reader, writer);
}

bool JSONGeometry::FromGeoJSON(const JSONNode *val, string_t &result, Vector &result_vector, std::string &error) {
	WKBWriter writer;
	try {
		FromGeoJSONRecursive(*val, writer, GeometryHasZ(val));
		const auto &buffer = writer.GetBuffer();
		const string_t wkb(buffer.data(), NumericCast<uint32_t>(buffer.size()));
		// Let the core geometry code validate and normalize what we produced
		return Geometry::FromBinary(wkb, result, StringVector::GetStringHeap(result_vector), true);
	} catch (const irs::SqlException &ex) {
		const auto code = ex.Error().errcode;
		if (code != ERRCODE_INVALID_TEXT_REPRESENTATION && code != ERRCODE_INVALID_BINARY_REPRESENTATION) {
			throw;
		}
		error = ex.Message();
		return false;
	}
}

bool JSONGeometry::IsGeoJSONGeometry(const JSONNode *val) {
	if (val->type != JSONValueType::OBJECT) {
		return false;
	}
	auto type_val = val->Get("type");
	if (!type_val || type_val->type != JSONValueType::STRING) {
		return false;
	}
	GeometryType type;
	if (!GeoJSONNameToGeometryType(type_val->str, type_val->size, type)) {
		return false;
	}
	const auto member = val->Get(type == GeometryType::GEOMETRYCOLLECTION ? "geometries" : "coordinates");
	return member && member->type == JSONValueType::ARRAY;
}

//===--------------------------------------------------------------------===//
// Scalar functions
//===--------------------------------------------------------------------===//
static void AsGeoJSONFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &lstate = JSONFunctionLocalState::ResetAndGet(state);

	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](const string_t &wkb) {
		return JSONCommon::WriteTo(result, wkb.GetSize(), lstate.writer,
		                           [&]() { JSONGeometry::ToGeoJSON(wkb, lstate.writer); });
	});
}

static void GeomFromGeoJSONFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &lstate = JSONFunctionLocalState::ResetAndGet(state);

	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](const string_t &input) {
		auto &root = JSONCommon::ReadBorrowedDocument(lstate.parser, input);
		string_t geom;
		std::string error;
		if (!JSONGeometry::FromGeoJSON(&root, geom, result, error)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG(error));
		}
		return geom;
	});
}

ScalarFunctionSet JSONFunctions::GetAsGeoJSONFunction() {
	ScalarFunctionSet set("st_asgeojson");
	ScalarFunction fun({}, LogicalType::JSON(), AsGeoJSONFunction, nullptr, nullptr, JSONFunctionLocalState::Init);
	fun.GetSignature().AddParameter("geom", LogicalType::GEOMETRY());
	fun.SetFallible();
	set.AddFunction(fun);
	return set;
}

ScalarFunctionSet JSONFunctions::GetGeomFromGeoJSONFunction() {
	ScalarFunctionSet set("st_geomfromgeojson");
	for (const auto &input_type : std::vector<LogicalType> {LogicalType::VARCHAR, LogicalType::JSON()}) {
		ScalarFunction fun({}, LogicalType::GEOMETRY(), GeomFromGeoJSONFunction, nullptr, nullptr,
		                   JSONFunctionLocalState::Init);
		fun.GetSignature().AddParameter("geojson", input_type);
		fun.SetFallible();
		set.AddFunction(fun);
	}
	return set;
}

} // namespace duckdb
