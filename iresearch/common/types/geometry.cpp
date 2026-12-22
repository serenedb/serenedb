#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/utils/shared.hpp"
#include "fast_float/fast_float.h"
#include "fmt/compile.h"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

//----------------------------------------------------------------------------------------------------------------------
// Internals
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {

static inline VertexXY BSwap(const VertexXY &v) {
	VertexXY result;
	result.x = BSwap(v.x);
	result.y = BSwap(v.y);
	return result;
}

static inline VertexXYZ BSwap(const VertexXYZ &v) {
	VertexXYZ result;
	result.x = BSwap(v.x);
	result.y = BSwap(v.y);
	result.z = BSwap(v.z);
	return result;
}

static inline VertexXYM BSwap(const VertexXYM &v) {
	VertexXYM result;
	result.x = BSwap(v.x);
	result.y = BSwap(v.y);
	result.m = BSwap(v.m);
	return result;
}

static inline VertexXYZM BSwap(const VertexXYZM &v) {
	VertexXYZM result;
	result.x = BSwap(v.x);
	result.y = BSwap(v.y);
	result.z = BSwap(v.z);
	result.m = BSwap(v.m);
	return result;
}

namespace {

class FixedSizeBlobWriter {
public:
	FixedSizeBlobWriter(char *data, uint32_t size) : beg(data), pos(data), end(data + size) {
	}

	template <class T>
	void Write(const T &value) {
		if (pos + sizeof(T) > end) {
			throw InvalidInputException("Writing beyond end of binary data at position %zu", pos - beg);
		}
		auto le_value = BSwapIfBE(value);
		memcpy(pos, &le_value, sizeof(T));
		pos += sizeof(T);
	}

	void Write(const char *data, size_t size) {
		if (size == 0) {
			return; // nothing to write
		}
		if (pos + size > end) {
			throw InvalidInputException("Writing beyond end of binary data at position %zu", pos - beg);
		}
		memcpy(pos, data, size);
		pos += size;
	}

	void Skip(size_t size) {
		if (pos + size > end) {
			throw InvalidInputException("Skipping beyond end of binary data at position %zu", pos - beg);
		}
		pos += size;
	}

	size_t GetPosition() const {
		return static_cast<idx_t>(pos - beg);
	}

private:
	const char *beg;
	char *pos;
	const char *end;
};

class TextWriter {
public:
	explicit TextWriter(char *out_p) : out(out_p) {
	}
	template <size_t MAX_SIZE>
	void Write(const std::array<char, MAX_SIZE> &padded, size_t size) {
		memcpy(out, padded.data(), MAX_SIZE);
		out += size;
	}
	void Write(std::string_view str) {
		memcpy(out, str.data(), str.size());
		out += str.size();
	}
	void Write(char c) {
		*out++ = c;
	}
	void Write(double value) {
		out = duckdb_fmt::format_to(out, FMT_COMPILE("{}"), value);
	}
	char *End() const {
		return out;
	}

private:
	char *out;
};

class TextReader {
public:
	TextReader(const char *text, const uint32_t size) : beg(text), pos(text), end(text + size) {
	}

	bool TryMatch(const char *str) {
		auto ptr = pos;
		while (*str && pos < end && absl::ascii_tolower(*pos) == absl::ascii_tolower(*str)) {
			pos++;
			str++;
		}
		if (*str == '\0') {
			SkipWhitespace(); // remove trailing whitespace
			return true;      // matched
		}
		pos = ptr;    // reset position
		return false; // not matched
	}

	bool TryMatch(char c) {
		if (pos < end && absl::ascii_tolower(*pos) == absl::ascii_tolower(c)) {
			pos++;
			SkipWhitespace(); // remove trailing whitespace
			return true;      // matched
		}
		return false; // not matched
	}

	bool Match(const char *str) {
		if (TryMatch(str)) {
			return true;
		}
		// Check if this would go EOF
		if (pos + strlen(str) >= end) {
			return SetError("Expected '%s' but got end of input", str);
		}
		return SetError("Expected '%s' but got '%c'", str, *pos);
	}

	bool Match(char c) {
		if (TryMatch(c)) {
			return true;
		}
		if (pos >= end) {
			return SetError("Expected '%c' but got end of input", c);
		}
		return SetError("Expected '%c' but got '%c'", c, *pos);
	}

	bool MatchNumber(double &num) {
		// Now use fast_float to parse the number
		const auto res = duckdb_fast_float::from_chars(pos, end, num);
		if (res.ec != std::errc()) {
			return SetError("Expected number");
		}

		pos = res.ptr; // update position to the end of the parsed number

		SkipWhitespace(); // remove trailing whitespace
		return true;
	}

	idx_t GetPosition() const {
		return static_cast<idx_t>(pos - beg);
	}

	bool IsAtEnd() {
		SkipWhitespace();
		return pos >= end;
	}

	void Reset() {
		pos = beg;
	}

	//! Records a parse error at the current position, always returns false
	template <class... ARGS>
	bool SetError(const char *raw_msg, ARGS... args) {
		error_message = StringUtil::Format(raw_msg, args...);
		error_offset = UnsafeNumericCast<idx_t>(pos - beg);
		return false;
	}

	std::string GetErrorMessage() const {
		return absl::StrCat("Failed to parse geometry: ", error_message, " at offset ", error_offset);
	}

	InvalidInputException MakeError() const {
		if (query_location.IsValid()) {
			// point at the specific byte within the WKT literal where parsing failed
			const QueryLocation expr_location(query_location.Start() + error_offset, 0);
			return InvalidInputException(Exception::InitializeExtraInfo(expr_location), GetErrorMessage());
		}
		return InvalidInputException(GetErrorMessage());
	}

	void SetQueryLocation(QueryLocation location) {
		query_location = location;
	}

	void SkipWhitespace() {
		while (pos < end && absl::ascii_isspace(*pos)) {
			pos++;
		}
	}

private:
	const char *beg;
	const char *pos;
	const char *end;
	QueryLocation query_location;
	std::string error_message;
	idx_t error_offset = 0;
};

constexpr std::string_view kTypeNames[] = {"INVALID",    "POINT",           "LINESTRING",   "POLYGON",
                                           "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"};

constexpr std::string_view GetTypeName(GeometryType type) {
	return kTypeNames[static_cast<uint8_t>(type)];
}

struct GeometryTag {
	std::array<char, 23> text;
	uint8_t size;
};

constexpr auto kGeometryTags = [] {
	constexpr std::string_view kFlags[] = {" ", " Z ", " M ", " ZM "};
	std::array<std::array<GeometryTag, std::size(kFlags)>, std::size(kTypeNames)> tags = {};
	for (size_t type = 0; type < std::size(kTypeNames); type++) {
		for (size_t flag = 0; flag < std::size(kFlags); flag++) {
			auto &tag = tags[type][flag];
			for (const auto part : {kTypeNames[type], kFlags[flag]}) {
				for (const auto c : part) {
					tag.text[tag.size++] = c;
				}
			}
		}
	}
	return tags;
}();

constexpr GeometryType GetPartType(GeometryType multi_type) {
	return static_cast<GeometryType>(static_cast<uint8_t>(multi_type) - 3);
}

constexpr uint32_t GetDimensions(VertexType type) {
	return 2 + HasZ(type) + HasM(type);
}

//! Returns false if the text is not valid WKT, the error is recorded in the reader
bool FromStringRecursive(TextReader &reader, WKBWriter &writer, uint32_t depth, bool parent_has_z, bool parent_has_m) {
	StackDepth::Check();

	// Skip leading whitespace
	reader.SkipWhitespace();

	// EWKT dialect (ignore SRID if present)
	if (reader.TryMatch("SRID")) {
		if (!reader.Match('=')) {
			return false;
		}
		double srid;
		if (!reader.MatchNumber(srid)) {
			return false;
		}
		if (!reader.Match(';')) {
			return false;
		}
	}

	GeometryType type = GeometryType::INVALID;

	if (reader.TryMatch("point")) {
		type = GeometryType::POINT;
	} else if (reader.TryMatch("linestring")) {
		type = GeometryType::LINESTRING;
	} else if (reader.TryMatch("polygon")) {
		type = GeometryType::POLYGON;
	} else if (reader.TryMatch("multipoint")) {
		type = GeometryType::MULTIPOINT;
	} else if (reader.TryMatch("multilinestring")) {
		type = GeometryType::MULTILINESTRING;
	} else if (reader.TryMatch("multipolygon")) {
		type = GeometryType::MULTIPOLYGON;
	} else if (reader.TryMatch("geometrycollection")) {
		type = GeometryType::GEOMETRYCOLLECTION;
	} else {
		return reader.SetError("Unknown geometry type");
	}

	const auto has_z = reader.TryMatch("z");
	const auto has_m = reader.TryMatch("m");

	const auto is_empty = reader.TryMatch("empty");

	if ((depth != 0) && ((parent_has_z != has_z) || (parent_has_m != has_m))) {
		return reader.SetError("Geometry has inconsistent Z/M dimensions");
	}

	// How many dimensions does this geometry have?
	const uint32_t dims = 2 + (has_z ? 1 : 0) + (has_m ? 1 : 0);

	// WKB type
	const auto meta = static_cast<uint32_t>(type) + (has_z ? 1000 : 0) + (has_m ? 2000 : 0);
	// Write the geometry type and vertex type
	writer.Write<uint8_t>(1); // LE Byte Order
	writer.Write<uint32_t>(meta);

	switch (type) {
	case GeometryType::POINT: {
		if (is_empty) {
			for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
				// Write NaN for each dimension, if point is empty
				writer.Write<double>(std::numeric_limits<double>::quiet_NaN());
			}
		} else {
			if (!reader.Match('(')) {
				return false;
			}
			for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
				double value;
				if (!reader.MatchNumber(value)) {
					return false;
				}
				writer.Write<double>(value);
			}
			if (!reader.Match(')')) {
				return false;
			}
		}
	} break;
	case GeometryType::LINESTRING: {
		if (is_empty) {
			writer.Write<uint32_t>(0); // No vertices in empty linestring
			break;
		}
		auto vert_count = writer.Reserve<uint32_t>();
		if (!reader.Match('(')) {
			return false;
		}
		do {
			for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
				double value;
				if (!reader.MatchNumber(value)) {
					return false;
				}
				writer.Write<double>(value);
			}
			vert_count.value++;
		} while (reader.TryMatch(','));
		if (!reader.Match(')')) {
			return false;
		}
		writer.Write(vert_count);
	} break;
	case GeometryType::POLYGON: {
		if (is_empty) {
			writer.Write<uint32_t>(0);
			break; // No rings in empty polygon
		}
		auto ring_count = writer.Reserve<uint32_t>();
		if (!reader.Match('(')) {
			return false;
		}
		do {
			auto vert_count = writer.Reserve<uint32_t>();
			if (!reader.Match('(')) {
				return false;
			}
			do {
				for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
					double value;
					if (!reader.MatchNumber(value)) {
						return false;
					}
					writer.Write<double>(value);
				}
				vert_count.value++;
			} while (reader.TryMatch(','));
			if (!reader.Match(')')) {
				return false;
			}
			writer.Write(vert_count);
			ring_count.value++;
		} while (reader.TryMatch(','));
		if (!reader.Match(')')) {
			return false;
		}
		writer.Write(ring_count);
	} break;
	case GeometryType::MULTIPOINT: {
		if (is_empty) {
			writer.Write<uint32_t>(0); // No points in empty multipoint
			break;
		}
		auto part_count = writer.Reserve<uint32_t>();
		if (!reader.Match('(')) {
			return false;
		}
		do {
			bool has_paren = reader.TryMatch('(');

			const auto part_meta = static_cast<uint32_t>(GeometryType::POINT) + (has_z ? 1000 : 0) + (has_m ? 2000 : 0);
			writer.Write<uint8_t>(1);
			writer.Write<uint32_t>(part_meta);

			if (reader.TryMatch("EMPTY")) {
				for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
					// Write NaN for each dimension, if point is empty
					writer.Write<double>(std::numeric_limits<double>::quiet_NaN());
				}
			} else {
				for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
					double value;
					if (!reader.MatchNumber(value)) {
						return false;
					}
					writer.Write<double>(value);
				}
			}
			if (has_paren) {
				if (!reader.Match(')')) { // Match the closing parenthesis if it was opened
					return false;
				}
			}
			part_count.value++;
		} while (reader.TryMatch(','));
		if (!reader.Match(')')) {
			return false;
		}
		writer.Write(part_count);
	} break;
	case GeometryType::MULTILINESTRING: {
		if (is_empty) {
			writer.Write<uint32_t>(0);
			return true; // No linestrings in empty multilinestring
		}
		auto part_count = writer.Reserve<uint32_t>();
		if (!reader.Match('(')) {
			return false;
		}
		do {
			const auto part_meta =
			    static_cast<uint32_t>(GeometryType::LINESTRING) + (has_z ? 1000 : 0) + (has_m ? 2000 : 0);
			writer.Write<uint8_t>(1);
			writer.Write<uint32_t>(part_meta);

			if (reader.TryMatch("EMPTY")) {
				writer.Write<uint32_t>(0); // No vertices in empty linestring
				part_count.value++;
			} else {
				auto vert_count = writer.Reserve<uint32_t>();
				if (!reader.Match('(')) {
					return false;
				}
				do {
					for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
						double value;
						if (!reader.MatchNumber(value)) {
							return false;
						}
						writer.Write<double>(value);
					}
					vert_count.value++;
				} while (reader.TryMatch(','));
				if (!reader.Match(')')) {
					return false;
				}
				writer.Write(vert_count);
				part_count.value++;
			}
		} while (reader.TryMatch(','));
		if (!reader.Match(')')) {
			return false;
		}
		writer.Write(part_count);
	} break;
	case GeometryType::MULTIPOLYGON: {
		if (is_empty) {
			writer.Write<uint32_t>(0); // No polygons in empty multipolygon
			break;
		}
		auto part_count = writer.Reserve<uint32_t>();
		if (!reader.Match('(')) {
			return false;
		}
		do {
			const auto part_meta =
			    static_cast<uint32_t>(GeometryType::POLYGON) + (has_z ? 1000 : 0) + (has_m ? 2000 : 0);
			writer.Write<uint8_t>(1);
			writer.Write<uint32_t>(part_meta);

			if (reader.TryMatch("EMPTY")) {
				writer.Write<uint32_t>(0); // No rings in empty polygon
				part_count.value++;
			} else {
				auto ring_count = writer.Reserve<uint32_t>();
				if (!reader.Match('(')) {
					return false;
				}
				do {
					auto vert_count = writer.Reserve<uint32_t>();
					if (!reader.Match('(')) {
						return false;
					}
					do {
						for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
							double value;
							if (!reader.MatchNumber(value)) {
								return false;
							}
							writer.Write<double>(value);
						}
						vert_count.value++;
					} while (reader.TryMatch(','));
					if (!reader.Match(')')) {
						return false;
					}
					writer.Write(vert_count);
					ring_count.value++;
				} while (reader.TryMatch(','));
				if (!reader.Match(')')) {
					return false;
				}
				writer.Write(ring_count);
				part_count.value++;
			}
		} while (reader.TryMatch(','));
		if (!reader.Match(')')) {
			return false;
		}
		writer.Write(part_count);
	} break;
	case GeometryType::GEOMETRYCOLLECTION: {
		if (is_empty) {
			writer.Write<uint32_t>(0); // No geometries in empty geometry collection
			break;
		}
		auto part_count = writer.Reserve<uint32_t>();
		if (!reader.Match('(')) {
			return false;
		}
		do {
			// Recursively parse the geometry inside the collection
			if (!FromStringRecursive(reader, writer, depth + 1, has_z, has_m)) {
				return false;
			}
			part_count.value++;
		} while (reader.TryMatch(','));
		if (!reader.Match(')')) {
			return false;
		}
		writer.Write(part_count);
	} break;
	default:
		return reader.SetError("Unknown geometry type %d", static_cast<int>(type));
	}
	return true;
}

class GeometryTextFormatter {
public:
	GeometryTextFormatter(const string_t &geom, char *out)
	    : reader(geom.GetData(), static_cast<uint32_t>(geom.GetSize())), writer(out) {
	}

	char *Format() {
		FormatGeometry(true);
		return writer.End();
	}

private:
	void FormatGeometry(bool is_root) {
		StackDepth::Check();

		const auto [type, read_type] = reader.ReadHeader();
		if (is_root) {
			vertex_type = read_type;
		} else if (vertex_type != read_type) [[unlikely]] {
			throw InvalidInputException("Geometry has inconsistent Z/M dimensions, starting at position %zu",
			                            reader.GetPosition());
		}

		const auto &tag = kGeometryTags[static_cast<uint8_t>(type)][static_cast<uint8_t>(vertex_type)];
		writer.Write(tag.text, tag.size);
		switch (type) {
		case GeometryType::POINT:
			FormatPoint<true>();
			break;
		case GeometryType::LINESTRING:
			FormatVertices();
			break;
		case GeometryType::POLYGON:
			FormatRings();
			break;
		case GeometryType::MULTIPOINT:
			FormatParts(type, [&] { FormatPoint<false>(); });
			break;
		case GeometryType::MULTILINESTRING:
			FormatParts(type, [&] { FormatVertices(); });
			break;
		case GeometryType::MULTIPOLYGON:
			FormatParts(type, [&] { FormatRings(); });
			break;
		default:
			FormatList([&] { FormatGeometry(false); });
			break;
		}
	}

	template <typename FORMAT>
	void FormatParts(GeometryType multi_type, FORMAT &&format_part) {
		FormatList([&] {
			const auto [type, read_type] = reader.ReadHeader();
			if (type != GetPartType(multi_type)) [[unlikely]] {
				throw InvalidInputException("Expected %s in %s but got %d", GetTypeName(GetPartType(multi_type)),
				                            GetTypeName(multi_type), static_cast<int>(type));
			}
			if (vertex_type != read_type) [[unlikely]] {
				throw InvalidInputException("Geometry has inconsistent Z/M dimensions in %s, starting at position %zu",
				                            GetTypeName(multi_type), reader.GetPosition());
			}
			format_part();
		});
	}

	template <typename FORMAT>
	void FormatList(FORMAT &&format_item) {
		const auto count = reader.Read<uint32_t>();
		if (count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t i = 0; i < count; i++) {
			if (i > 0) {
				writer.Write(", ");
			}
			format_item();
		}
		writer.Write(')');
	}

	void FormatVertices() {
		const auto dimensions = GetDimensions(vertex_type);
		FormatList([&] { WriteVertex(reader.Reserve(dimensions * sizeof(double)), dimensions); });
	}

	IRS_FORCE_INLINE void WriteVertex(const char *vertex, uint32_t dimensions) {
		for (uint32_t i = 0; i < dimensions; i++) {
			if (i > 0) {
				writer.Write(' ');
			}
			writer.Write(LoadLE<double>(const_data_ptr_cast(vertex + i * sizeof(double))));
		}
	}

	void FormatRings() {
		FormatList([&] { FormatVertices(); });
	}

	template <bool HAS_PARENTHESES>
	void FormatPoint() {
		const auto dimensions = GetDimensions(vertex_type);
		const auto vertex = reader.Reserve(dimensions * sizeof(double));
		auto is_empty = true;
		for (uint32_t i = 0; i < dimensions; i++) {
			is_empty &= std::isnan(LoadLE<double>(const_data_ptr_cast(vertex + i * sizeof(double))));
		}
		if (is_empty) {
			writer.Write("EMPTY");
			return;
		}
		if constexpr (HAS_PARENTHESES) {
			writer.Write('(');
		}
		WriteVertex(vertex, dimensions);
		if constexpr (HAS_PARENTHESES) {
			writer.Write(')');
		}
	}

	WKBReader reader;
	TextWriter writer;
	VertexType vertex_type = VertexType::XY;
};

constexpr std::string_view GetUnsupportedTypeName(uint32_t type_id) {
	constexpr std::string_view kNames[] = {
	    "CIRCULARSTRING",  "COMPOUNDCURVE",     "CURVEPOLYGON", "MULTICURVE",  "MULTISURFACE",    "CURVE",
	    "SURFACE",         "POLYHEDRALSURFACE", "TIN",          "TRIANGLE",    "CIRCLE",          "GEODESICSTRING",
	    "ELLIPTICALCURVE", "NURBSCURVE",        "CLOTHOID",     "SPIRALCURVE", "COMPOUNDSURFACE", "ORIENTABLESURFACE"};
	constexpr uint32_t kFirst = 8;
	constexpr uint32_t kAffinePlacement = 102;
	if (type_id >= kFirst && type_id < kFirst + std::size(kNames)) {
		return kNames[type_id - kFirst];
	}
	return type_id == kAffinePlacement ? "AFFINEPLACEMENT" : "UNKNOWN";
}

struct WKBHeader {
	GeometryType type;
	VertexType vertex_type;
	bool is_little_endian;
	bool is_normalized;
};

class WKBParser {
public:
	WKBParser(const string_t &wkb, MixedDimensions mixed_dimensions)
	    : beg(wkb.GetData()), pos(beg), end(beg + wkb.GetSize()), mixed_dimensions(mixed_dimensions) {
	}

	template <typename SINK>
	bool Parse(SINK &sink) {
		pos = beg;
		WKBHeader header;
		if (!ReadHeader(header) || !ParseBody(sink, header)) {
			return false;
		}
		if (pos != end) [[unlikely]] {
			return SetError("Unexpected trailing data at position %zu", pos - beg);
		}
		return true;
	}

	const std::string &GetErrorMessage() const {
		return error_message;
	}

private:
	template <typename SINK>
	bool ParsePart(SINK &sink, const WKBHeader &parent) {
		WKBHeader header;
		return ReadHeader(header) && CheckPart(parent, header) && ParseBody(sink, header);
	}

	template <typename SINK>
	IRS_FORCE_INLINE bool ParseBody(SINK &sink, const WKBHeader &header) {
		sink.WriteHeader(header);

		switch (header.type) {
		case GeometryType::POINT:
			return ParseVertices(sink, header, 1);
		case GeometryType::LINESTRING:
			return ParseVertices(sink, header);
		case GeometryType::POLYGON:
			return ParseList(sink, header, [&] { return ParseVertices(sink, header); });
		case GeometryType::GEOMETRYCOLLECTION:
			StackDepth::Check();
			[[fallthrough]];
		default:
			return ParseList(sink, header, [&] { return ParsePart(sink, header); });
		}
	}

	IRS_FORCE_INLINE bool ReadHeader(WKBHeader &header) {
		uint8_t byte_order;
		if (!Read(byte_order, true)) {
			return false;
		}
		if (byte_order > 1) [[unlikely]] {
			return SetError("Unsupported byte order %d in WKB", static_cast<int>(byte_order));
		}
		header.is_little_endian = byte_order == 1;

		uint32_t code;
		if (!Read(code, header.is_little_endian)) {
			return false;
		}
		const WKBTypeCode type_code(code);
		uint32_t srid = 0;
		if (type_code.has_srid && !Read(srid, header.is_little_endian)) {
			return false;
		}
		if (!type_code.HasValidVertexType()) [[unlikely]] {
			return SetError("Unsupported geometry flag %d in WKB", type_code.vertex_type_id);
		}
		header.vertex_type = type_code.GetVertexType();
		if (!type_code.HasValidType()) [[unlikely]] {
			constexpr std::string_view kFlags[] = {"", " Z", " M", " ZM"};
			return SetError("WKB type '%s%s' is not supported! (type id: %u, SRID: %u)",
			                GetUnsupportedTypeName(type_code.type_id), kFlags[type_code.vertex_type_id], code, srid);
		}
		header.type = type_code.GetType();
		header.is_normalized = header.is_little_endian && code == WKBTypeCode::Encode(header.type, header.vertex_type);
		return true;
	}

	bool CheckPart(const WKBHeader &parent, const WKBHeader &part) {
		if (parent.type != GeometryType::GEOMETRYCOLLECTION && part.type != GetPartType(parent.type)) [[unlikely]] {
			return SetError("Unexpected geometry type %d in a collection of type %d at position %zu",
			                static_cast<int>(part.type), static_cast<int>(parent.type), pos - beg);
		}
		if (parent.vertex_type != part.vertex_type && mixed_dimensions == MixedDimensions::REJECT) [[unlikely]] {
			return SetError("Geometry has inconsistent Z/M dimensions, starting at position %zu", pos - beg);
		}
		return true;
	}

	template <typename SINK, typename PARSE>
	bool ParseList(SINK &sink, const WKBHeader &header, PARSE &&parse_item) {
		uint32_t count;
		if (!Read(count, header.is_little_endian)) {
			return false;
		}
		sink.WriteCount(count);
		for (uint32_t i = 0; i < count; i++) {
			if (!parse_item()) {
				return false;
			}
		}
		return true;
	}

	template <typename SINK>
	bool ParseVertices(SINK &sink, const WKBHeader &header) {
		uint32_t count;
		if (!Read(count, header.is_little_endian)) {
			return false;
		}
		sink.WriteCount(count);
		return ParseVertices(sink, header, count);
	}

	template <typename SINK>
	bool ParseVertices(SINK &sink, const WKBHeader &header, idx_t count) {
		const auto size = count * GetDimensions(header.vertex_type) * sizeof(double);
		if (size > static_cast<idx_t>(end - pos)) [[unlikely]] {
			return SetError("Skipping beyond end of binary data at position %zu", pos - beg);
		}
		sink.WriteVertices(header, pos, count);
		pos += size;
		return true;
	}

	template <typename T>
	IRS_FORCE_INLINE bool Read(T &value, bool is_little_endian) {
		if (sizeof(T) > static_cast<idx_t>(end - pos)) [[unlikely]] {
			return SetError("Unexpected end of binary data at position %zu", pos - beg);
		}
		memcpy(&value, pos, sizeof(T));
		value = is_little_endian ? BSwapIfBE(value) : BSwapIfLE(value);
		pos += sizeof(T);
		return true;
	}

	template <typename... ARGS>
	[[gnu::noinline]] bool SetError(const char *format, ARGS... args) {
		error_message = StringUtil::Format(format, args...);
		return false;
	}

	const char *beg;
	const char *pos;
	const char *end;
	MixedDimensions mixed_dimensions;
	std::string error_message;
};

class WKBAnalyzer {
public:
	void WriteHeader(const WKBHeader &header) {
		size += sizeof(uint8_t) + sizeof(uint32_t);
		const auto vertex_type_id = static_cast<uint8_t>(header.vertex_type);
		all_dimensions &= vertex_type_id;
		any_dimensions |= vertex_type_id;
		is_normalized &= header.is_normalized;
	}
	void WriteCount(uint32_t) {
		size += sizeof(uint32_t);
	}
	void WriteVertices(const WKBHeader &, const char *, idx_t count) {
		vertex_count += count;
	}

	bool IsNormalized() const {
		return is_normalized && all_dimensions == any_dimensions;
	}
	VertexType GetVertexType() const {
		return static_cast<VertexType>(any_dimensions);
	}
	idx_t GetSize() const {
		return size + vertex_count * GetDimensions(GetVertexType()) * sizeof(double);
	}

private:
	idx_t size = 0;
	idx_t vertex_count = 0;
	uint8_t all_dimensions = static_cast<uint8_t>(VertexType::XYZM);
	uint8_t any_dimensions = static_cast<uint8_t>(VertexType::XY);
	bool is_normalized = true;
};

class WKBNormalizer {
public:
	WKBNormalizer(string_t &blob, VertexType vertex_type)
	    : writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob.GetSize())), vertex_type(vertex_type) {
	}

	void WriteHeader(const WKBHeader &header) {
		writer.Write<uint8_t>(1);
		writer.Write<uint32_t>(WKBTypeCode::Encode(header.type, vertex_type));
	}
	void WriteCount(uint32_t count) {
		writer.Write(count);
	}
	void WriteVertices(const WKBHeader &header, const char *vertices, idx_t count) {
		const auto read = [&] {
			double value;
			memcpy(&value, vertices, sizeof(double));
			vertices += sizeof(double);
			return header.is_little_endian ? BSwapIfBE(value) : BSwapIfLE(value);
		};
		for (idx_t i = 0; i < count; i++) {
			const auto x = read();
			const auto y = read();
			const auto is_empty = header.type == GeometryType::POINT && std::isnan(x) && std::isnan(y);
			const auto missing = is_empty ? std::numeric_limits<double>::quiet_NaN() : 0.0;
			const auto z = HasZ(header.vertex_type) ? read() : missing;
			const auto m = HasM(header.vertex_type) ? read() : missing;
			writer.Write(x);
			writer.Write(y);
			if (HasZ(vertex_type)) {
				writer.Write(z);
			}
			if (HasM(vertex_type)) {
				writer.Write(m);
			}
		}
	}

private:
	FixedSizeBlobWriter writer;
	VertexType vertex_type;
};

class NanAxes {
public:
	template <typename VERTEX_TYPE>
	void Add(const VERTEX_TYPE &vertex) {
		x |= std::isnan(vertex.x);
		y |= std::isnan(vertex.y);
		if constexpr (VERTEX_TYPE::HAS_Z) {
			z |= std::isnan(vertex.z);
		}
		if constexpr (VERTEX_TYPE::HAS_M) {
			m |= std::isnan(vertex.m);
		}
	}

	bool IsEmpty() const {
		return !x && !y && !z && !m;
	}

private:
	bool x = false;
	bool y = false;
	bool z = false;
	bool m = false;
};

bool IsStoredPoint(const string_t &wkb) {
	constexpr std::array<char, 5> kHeader = {1, static_cast<char>(GeometryType::POINT), 0, 0, 0};
	return wkb.GetSize() == kHeader.size() + sizeof(VertexXY) &&
	       memcmp(wkb.GetData(), kHeader.data(), kHeader.size()) == 0;
}

//! Returns false if the text is not valid WKT, the error is recorded in the reader
bool TryParseWKT(TextReader &reader, string_t &result, StringHeap &heap, bool &trailing_text) {
	WKBWriter writer;
	trailing_text = false;
	if (!FromStringRecursive(reader, writer, 0, false, false)) {
		return false;
	}
	// Check whether reader has consumed over all meaningful characters.
	if (!reader.IsAtEnd()) {
		trailing_text = true;
		return reader.SetError("Unexpected trailing text");
	}
	const auto &buffer = writer.GetBuffer();
	result = heap.AddBlob(buffer.data(), buffer.size());
	return true;
}

IRS_NO_INLINE bool TryRewriteBinary(const string_t &wkb, string_t &result, StringHeap &heap,
                                    MixedDimensions mixed_dimensions, std::string &error_message) {
	WKBParser parser(wkb, mixed_dimensions);
	WKBAnalyzer analyzer;
	if (!parser.Parse(analyzer)) {
		error_message = parser.GetErrorMessage();
		return false;
	}
	if (analyzer.IsNormalized()) {
		result = wkb;
		return true;
	}
	result = heap.EmptyString(analyzer.GetSize());
	WKBNormalizer normalizer(result, analyzer.GetVertexType());
	parser.Parse(normalizer);
	result.Finalize();
	return true;
}

bool TryParseText(const string_t &text, TextReader &reader, string_t &result, StringHeap &heap, bool &trailing_text) {
	if (text.GetSize() > 0 && text.GetData()[0] == '0') {
		trailing_text = false;
		std::string error;
		return Geometry::TryFromHexBinary(text, result, heap, MixedDimensions::REJECT, error) ||
		       reader.SetError("Invalid hexadecimal WKB");
	}
	return TryParseWKT(reader, result, heap, trailing_text);
}

} // namespace

} // namespace duckdb

//----------------------------------------------------------------------------------------------------------------------
// Public interface
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {

bool Geometry::TryNormalizeBinary(const string_t &wkb, string_t &result, StringHeap &heap,
                                  MixedDimensions mixed_dimensions, std::string &error_message) {
	if (IsStoredPoint(wkb)) {
		result = wkb;
		return true;
	}
	return TryRewriteBinary(wkb, result, heap, mixed_dimensions, error_message);
}

bool Geometry::TryFromBinary(const string_t &wkb, string_t &result, StringHeap &heap, std::string &error_message) {
	if (!TryNormalizeBinary(wkb, result, heap, MixedDimensions::REJECT, error_message)) {
		return false;
	}
	if (result.GetData() == wkb.GetData()) {
		result = heap.AddBlob(wkb);
	}
	return true;
}

bool Geometry::FromBinary(const string_t &wkb, string_t &result, StringHeap &heap, bool strict) {
	std::string error_message;
	if (TryFromBinary(wkb, result, heap, error_message)) {
		return true;
	}
	if (strict) {
		throw InvalidInputException(error_message);
	}
	return false;
}

bool Geometry::FromBinary(const Vector &source, Vector &result, idx_t count, bool strict) {
	auto &heap = StringVector::GetStringHeap(result);
	auto all_ok = true;
	UnaryExecutor::Execute<string_t, string_t>(
	    source, result, count, [&](const string_t &wkb) -> std::optional<string_t> {
		    string_t geom;
		    if (!FromBinary(wkb, geom, heap, strict)) {
			    all_ok = false;
			    return std::nullopt;
		    }
		    return geom;
	    });
	return all_ok;
}

bool Geometry::TryFromHexBinary(const string_t &hex, string_t &result, StringHeap &heap,
                                MixedDimensions mixed_dimensions, std::string &error_message) {
	if (hex.GetSize() % 2 != 0) {
		error_message = "Invalid HEX WKB string, length must be even.";
		return false;
	}
	auto wkb = heap.EmptyString(hex.GetSize() / 2);
	const auto digits = hex.GetData();
	const auto out = wkb.GetDataWriteable();
	for (idx_t i = 0; i < wkb.GetSize(); i++) {
		const auto high = digits[2 * i];
		const auto low = digits[2 * i + 1];
		if (!absl::IsHexDigit(high) || !absl::IsHexDigit(low)) {
			error_message = StringUtil::Format("Invalid character in HEX WKB string: '%c%c'", high, low);
			return false;
		}
		out[i] = static_cast<char>(absl::HexDigitValue(high) << 4 | absl::HexDigitValue(low));
	}
	wkb.Finalize();
	if (!TryNormalizeBinary(wkb, result, heap, mixed_dimensions, error_message)) {
		error_message = absl::StrCat("Could not parse HEX WKB string: ", error_message);
		return false;
	}
	return true;
}

void Geometry::ToBinary(const Vector &source, Vector &result) {
	// We are currently using WKB internally, so just copy as-is!
	result.Reinterpret(source);
}

bool Geometry::TryFromString(const string_t &wkt_text, string_t &result, StringHeap &heap, std::string &error_message) {
	TextReader reader(wkt_text.GetData(), static_cast<uint32_t>(wkt_text.GetSize()));
	bool trailing_text;
	if (!TryParseText(wkt_text, reader, result, heap, trailing_text)) {
		error_message = reader.GetErrorMessage();
		return false;
	}
	return true;
}

bool Geometry::FromString(const string_t &wkt_text, string_t &result, StringHeap &heap, bool strict,
                          QueryLocation query_location) {
	TextReader reader(wkt_text.GetData(), static_cast<uint32_t>(wkt_text.GetSize()));
	reader.SetQueryLocation(query_location);
	bool trailing_text;
	if (TryParseText(wkt_text, reader, result, heap, trailing_text)) {
		return true;
	}
	if (trailing_text && !strict) {
		return false;
	}
	throw reader.MakeError();
}

bool Geometry::FromString(const string_t &wkt_text, string_t &result, Vector &result_vector, bool strict) {
	return FromString(wkt_text, result, StringVector::GetStringHeap(result_vector), strict, optional_idx::Invalid());
}

idx_t Geometry::TextBound(const string_t &geom) {
	return 6 * geom.GetSize() + 64;
}

char *Geometry::WriteText(const string_t &geom, char *out) {
	return GeometryTextFormatter(geom, out).Format();
}

string_t Geometry::ToString(StringHeap &heap, const string_t &geom) {
	auto &allocator = heap.GetAllocator();
	const auto bound = TextBound(geom);
	const auto buffer = StringVector::AllocateShrinkableBuffer(allocator, bound);
	const auto end = WriteText(geom, char_ptr_cast(buffer));
	return StringVector::FinalizeShrinkableBuffer(allocator, buffer, bound,
	                                              NumericCast<idx_t>(end - char_ptr_cast(buffer)));
}

std::pair<GeometryType, VertexType> Geometry::GetType(const string_t &wkb) {
	WKBReader reader(wkb.GetData(), static_cast<uint32_t>(wkb.GetSize()));
	return reader.ReadHeader();
}

template <NanOrdinate NAN_ORDINATE, class VERTEX_TYPE>
static uint32_t ParseVerticesInternal(WKBReader &reader, GeometryExtent &extent, uint32_t vert_count, bool check_nan) {
	uint32_t count = 0;

	// Issue a single .Reserve() for all vertices, to minimize bounds checking overhead
	const auto ptr = const_data_ptr_cast(reader.Reserve(vert_count * sizeof(VERTEX_TYPE)));
	if (NAN_ORDINATE == NanOrdinate::UNKNOWN && !check_nan) {
		auto known = extent;
		NanAxes nan_axes;
		for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
			const auto vertex = LoadLE<VERTEX_TYPE>(ptr + vert_idx * sizeof(VERTEX_TYPE));
			known.Extend<NanOrdinate::MISSING>(vertex);
			nan_axes.Add(vertex);
		}
		if (nan_axes.IsEmpty()) {
			extent = known;
			return vert_count;
		}
	}
	for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
		const auto vertex = LoadLE<VERTEX_TYPE>(ptr + vert_idx * sizeof(VERTEX_TYPE));
		if (check_nan && vertex.AllNan()) {
			continue;
		}

		extent.Extend<NAN_ORDINATE>(vertex);
		count++;
	}
	return count;
}

template <NanOrdinate NAN_ORDINATE>
static uint32_t ParseVertices(WKBReader &reader, GeometryExtent &extent, uint32_t vert_count, VertexType type,
                              bool check_nan) {
	switch (type) {
	case VertexType::XY:
		return ParseVerticesInternal<NAN_ORDINATE, VertexXY>(reader, extent, vert_count, check_nan);
	case VertexType::XYZ:
		return ParseVerticesInternal<NAN_ORDINATE, VertexXYZ>(reader, extent, vert_count, check_nan);
	case VertexType::XYM:
		return ParseVerticesInternal<NAN_ORDINATE, VertexXYM>(reader, extent, vert_count, check_nan);
	case VertexType::XYZM:
		return ParseVerticesInternal<NAN_ORDINATE, VertexXYZM>(reader, extent, vert_count, check_nan);
	default:
		throw InvalidInputException("Unsupported vertex type %d in WKB", static_cast<int>(type));
	}
}

template <NanOrdinate NAN_ORDINATE>
uint32_t Geometry::GetExtent(const string_t &wkb, GeometryExtent &extent, bool &has_any_empty) {
	if (IsStoredPoint(wkb)) {
		const auto vertex = LoadLE<VertexXY>(const_data_ptr_cast(wkb.GetData()) + wkb.GetSize() - sizeof(VertexXY));
		if (vertex.AllNan()) {
			has_any_empty = true;
			return 0;
		}
		extent.Extend<NAN_ORDINATE>(vertex);
		return 1;
	}
	WKBReader reader(wkb.GetData(), static_cast<uint32_t>(wkb.GetSize()));

	uint32_t vertex_count = 0;

	while (!reader.IsAtEnd()) {
		const auto [geom_type, vert_type] = reader.ReadHeader();

		switch (geom_type) {
		case GeometryType::POINT: {
			const auto parsed_count = ParseVertices<NAN_ORDINATE>(reader, extent, 1, vert_type, true);
			if (parsed_count == 0) {
				has_any_empty = true;
				continue;
			}
			vertex_count += parsed_count;
		} break;
		case GeometryType::LINESTRING: {
			const auto vert_count = reader.Read<uint32_t>();
			if (vert_count == 0) {
				has_any_empty = true;
				continue;
			}
			vertex_count += ParseVertices<NAN_ORDINATE>(reader, extent, vert_count, vert_type, false);
		} break;
		case GeometryType::POLYGON: {
			const auto ring_count = reader.Read<uint32_t>();
			if (ring_count == 0) {
				has_any_empty = true;
				continue;
			}
			for (uint32_t ring_idx = 0; ring_idx < ring_count; ring_idx++) {
				const auto vert_count = reader.Read<uint32_t>();
				if (vert_count == 0) {
					has_any_empty = true;
					continue;
				}
				vertex_count += ParseVertices<NAN_ORDINATE>(reader, extent, vert_count, vert_type, false);
			}
		} break;
		case GeometryType::MULTIPOINT:
		case GeometryType::MULTILINESTRING:
		case GeometryType::MULTIPOLYGON:
		case GeometryType::GEOMETRYCOLLECTION: {
			const auto part_count = reader.Read<uint32_t>();
			if (part_count == 0) {
				has_any_empty = true;
			}
		} break;
		default:
			throw InvalidInputException("Unsupported geometry type %d in WKB", static_cast<int>(geom_type));
		}
	}
	return vertex_count;
}

template uint32_t Geometry::GetExtent<NanOrdinate::UNKNOWN>(const string_t &, GeometryExtent &, bool &);
template uint32_t Geometry::GetExtent<NanOrdinate::MISSING>(const string_t &, GeometryExtent &, bool &);

//----------------------------------------------------------------------------------------------------------------------
// Shredding
//----------------------------------------------------------------------------------------------------------------------

template <class V = VertexXY>
static void ToPoints(const Vector &source_vec, Vector &target_vec, idx_t row_count) {
	const auto geom_data = source_vec.Values<string_t>();
	auto vert_writer = FlatVector::Writer<typename V::STRUCT_TYPE>(target_vec, row_count);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		auto geom_entry = geom_data[row_idx];
		if (!geom_entry.IsValid()) {
			vert_writer.WriteNull();
			continue;
		}

		const auto &blob = geom_entry.GetValue();
		const auto blob_data = blob.GetData();
		const auto blob_size = blob.GetSize();

		WKBReader reader(blob_data, static_cast<uint32_t>(blob_size));

		// Skip byte order and type/meta
		reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));

		vert_writer.ForEach([&](auto &child_writer) { child_writer.WriteValue(reader.Read<double>()); });
	}
}

template <class V = VertexXY>
static void FromPoints(const Vector &source_vec, Vector &target_vec, idx_t row_count, idx_t result_offset) {
	auto vert_iter = source_vec.Values<typename V::STRUCT_TYPE>();
	auto result_data = FlatVector::Writer<string_t>(target_vec, row_count, result_offset);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		const auto vert_entry = vert_iter[row_idx];
		if (!vert_entry.IsValid()) {
			result_data.WriteNull();
			continue;
		}

		// byte order + type/meta + vertex data
		const auto blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(V);
		auto &blob = result_data.WriteEmptyString(blob_size);
		const auto blob_data = blob.GetDataWriteable();

		FixedSizeBlobWriter writer(blob_data, static_cast<uint32_t>(blob_size));

		const auto meta = static_cast<uint32_t>(GeometryType::POINT) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

		writer.Write<uint8_t>(1);     // Little-endian
		writer.Write<uint32_t>(meta); // Type/meta

		// Write vertex data
		vert_entry.ForEach([&](const auto &v) { writer.Write<double>(v.GetValueUnsafe()); });

		blob.Finalize();
	}
}

template <class V = VertexXY>
static void ToLineStrings(const Vector &source_vec, Vector &target_vec, idx_t row_count) {
	auto geom_data = source_vec.Values<string_t>();
	auto list_writer = FlatVector::Writer<VectorListType<typename V::STRUCT_TYPE>>(target_vec, row_count);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		auto geom_entry = geom_data[row_idx];
		if (!geom_entry.IsValid()) {
			list_writer.WriteNull();
			continue;
		}

		const auto &blob = geom_entry.GetValue();
		WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));

		// Skip byte order and type/meta
		reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
		const auto vert_count = reader.Read<uint32_t>();

		for (auto &vert_writer : list_writer.WriteList(vert_count)) {
			vert_writer.ForEach([&](auto &dim_writer) { dim_writer.WriteValue(reader.Read<double>()); });
		}
	}
}

template <class V = VertexXY>
static void FromLineStrings(const Vector &source_vec, Vector &target_vec, idx_t row_count, idx_t result_offset) {
	auto line_iter = source_vec.Values<VectorListType<typename V::STRUCT_TYPE>>();
	auto result_data = FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		const auto line_entry = line_iter[row_idx];
		if (!line_entry.IsValid()) {
			result_data.WriteNull();
			continue;
		}

		const auto vert_count = line_entry.GetListLength();

		// byte order + type/meta + vertex count + vertex data
		const auto blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t) + vert_count * sizeof(V);
		auto &blob = result_data.WriteEmptyString(blob_size);
		FixedSizeBlobWriter writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob_size));

		const auto meta =
		    static_cast<uint32_t>(GeometryType::LINESTRING) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

		writer.Write<uint8_t>(1);
		writer.Write<uint32_t>(meta);
		writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(vert_count));

		for (const auto vert_entry : line_entry.GetChildValues()) {
			vert_entry.ForEach([&](const auto &v) { writer.Write<double>(v.GetValueUnsafe()); });
		}

		blob.Finalize();
	}
}

template <class V = VertexXY>
static void ToPolygons(const Vector &source_vec, Vector &target_vec, idx_t row_count) {
	auto geom_data = source_vec.Values<string_t>();
	auto poly_writer =
	    FlatVector::Writer<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>(target_vec, row_count);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		auto geom_entry = geom_data[row_idx];
		if (!geom_entry.IsValid()) {
			poly_writer.WriteNull();
			continue;
		}
		const auto &blob = geom_entry.GetValue();
		WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
		reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
		const auto ring_count = reader.Read<uint32_t>();
		for (auto &ring_writer : poly_writer.WriteList(ring_count)) {
			const auto vert_count = reader.Read<uint32_t>();
			for (auto &vert_writer : ring_writer.WriteList(vert_count)) {
				vert_writer.ForEach([&](auto &dim_writer) { dim_writer.WriteValue(reader.Read<double>()); });
			}
		}
	}
}

template <class V = VertexXY>
static void FromPolygons(const Vector &source_vec, Vector &target_vec, idx_t row_count, idx_t result_offset) {
	auto poly_iter = source_vec.Values<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>();
	auto result_data = FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		const auto poly_entry = poly_iter[row_idx];
		if (!poly_entry.IsValid()) {
			result_data.WriteNull();
			continue;
		}

		const auto ring_count = poly_entry.GetListLength();

		// byte order + type/meta + ring count
		idx_t blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
		for (const auto ring_entry : poly_entry.GetChildValues()) {
			blob_size += sizeof(uint32_t) + ring_entry.GetListLength() * sizeof(V);
		}
		auto &blob = result_data.WriteEmptyString(blob_size);
		FixedSizeBlobWriter writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob_size));

		const auto meta = static_cast<uint32_t>(GeometryType::POLYGON) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

		writer.Write<uint8_t>(1);
		writer.Write<uint32_t>(meta);
		writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(ring_count));

		for (const auto ring_entry : poly_entry.GetChildValues()) {
			writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(ring_entry.GetListLength()));
			for (const auto vert_entry : ring_entry.GetChildValues()) {
				vert_entry.ForEach([&](const auto &v) { writer.Write<double>(v.GetValueUnsafe()); });
			}
		}

		blob.Finalize();
	}
}

template <class V = VertexXY>
static void ToMultiPoints(const Vector &source_vec, Vector &target_vec, idx_t row_count) {
	auto geom_data = source_vec.Values<string_t>();
	auto mult_writer = FlatVector::Writer<VectorListType<typename V::STRUCT_TYPE>>(target_vec, row_count);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		auto geom_value = geom_data[row_idx];
		if (!geom_value.IsValid()) {
			mult_writer.WriteNull();
			continue;
		}
		const auto &blob = geom_value.GetValue();
		WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
		reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
		const auto part_count = reader.Read<uint32_t>();
		for (auto &vert_writer : mult_writer.WriteList(part_count)) {
			reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
			vert_writer.ForEach([&](auto &dim_writer) { dim_writer.WriteValue(reader.Read<double>()); });
		}
	}
}

template <class V = VertexXY>
static void FromMultiPoints(const Vector &source_vec, Vector &target_vec, idx_t row_count, idx_t result_offset) {
	auto mult_iter = source_vec.Values<VectorListType<typename V::STRUCT_TYPE>>();
	auto result_data = FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		const auto mult_entry = mult_iter[row_idx];
		if (!mult_entry.IsValid()) {
			result_data.WriteNull();
			continue;
		}

		const auto part_count = mult_entry.GetListLength();

		// byte order + type/meta + part count + (point header + vertex) per part
		const auto blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t) +
		                       part_count * (sizeof(uint8_t) + sizeof(uint32_t) + sizeof(V));

		auto &blob = result_data.WriteEmptyString(blob_size);
		FixedSizeBlobWriter writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob_size));

		const auto meta =
		    static_cast<uint32_t>(GeometryType::MULTIPOINT) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

		writer.Write<uint8_t>(1);
		writer.Write<uint32_t>(meta);
		writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(part_count));

		const auto point_meta =
		    static_cast<uint32_t>(GeometryType::POINT) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
		for (const auto vert_entry : mult_entry.GetChildValues()) {
			writer.Write<uint8_t>(1);
			writer.Write<uint32_t>(point_meta);
			vert_entry.ForEach([&](const auto &v) { writer.Write<double>(v.GetValueUnsafe()); });
		}

		blob.Finalize();
	}
}

template <class V = VertexXY>
static void ToMultiLineStrings(const Vector &source_vec, Vector &target_vec, idx_t row_count) {
	source_vec.Flatten();
	const auto geom_data = FlatVector::GetData<string_t>(source_vec);
	auto mult_writer =
	    FlatVector::Writer<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>(target_vec, row_count);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		if (FlatVector::IsNull(source_vec, row_idx)) {
			mult_writer.WriteNull();
			continue;
		}
		const auto &blob = geom_data[row_idx];
		WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
		reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
		const auto line_count = reader.Read<uint32_t>();
		for (auto &line_writer : mult_writer.WriteList(line_count)) {
			reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
			const auto vert_count = reader.Read<uint32_t>();
			for (auto &vert_writer : line_writer.WriteList(vert_count)) {
				vert_writer.ForEach([&](auto &dim_writer) { dim_writer.WriteValue(reader.Read<double>()); });
			}
		}
	}
}

template <class V = VertexXY>
static void FromMultiLineStrings(const Vector &source_vec, Vector &target_vec, idx_t row_count, idx_t result_offset) {
	auto mult_iter = source_vec.Values<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>();
	auto result_data = FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		const auto mult_entry = mult_iter[row_idx];
		if (!mult_entry.IsValid()) {
			result_data.WriteNull();
			continue;
		}

		const auto line_count = mult_entry.GetListLength();

		// byte order + type/meta + line count
		idx_t blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
		for (const auto line_entry : mult_entry.GetChildValues()) {
			// line header (byte order + type/meta + vertex count) + vertex data
			blob_size += sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t) + line_entry.GetListLength() * sizeof(V);
		}

		auto &blob = result_data.WriteEmptyString(blob_size);
		FixedSizeBlobWriter writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob_size));

		const auto meta =
		    static_cast<uint32_t>(GeometryType::MULTILINESTRING) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

		writer.Write<uint8_t>(1);
		writer.Write<uint32_t>(meta);
		writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(line_count));

		const auto line_meta =
		    static_cast<uint32_t>(GeometryType::LINESTRING) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
		for (const auto line_entry : mult_entry.GetChildValues()) {
			writer.Write<uint8_t>(1);
			writer.Write<uint32_t>(line_meta);
			writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(line_entry.GetListLength()));
			for (const auto vert_entry : line_entry.GetChildValues()) {
				vert_entry.ForEach([&](const auto &v) { writer.Write<double>(v.GetValueUnsafe()); });
			}
		}

		blob.Finalize();
	}
}

template <class V = VertexXY>
static void ToMultiPolygons(const Vector &source_vec, Vector &target_vec, idx_t row_count) {
	source_vec.Flatten();
	const auto geom_data = FlatVector::GetData<string_t>(source_vec);
	auto mult_writer = FlatVector::Writer<VectorListType<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>>(
	    target_vec, row_count);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		if (FlatVector::IsNull(source_vec, row_idx)) {
			mult_writer.WriteNull();
			continue;
		}
		const auto &blob = geom_data[row_idx];
		WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
		reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
		const auto poly_count = reader.Read<uint32_t>();
		for (auto &poly_writer : mult_writer.WriteList(poly_count)) {
			reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
			const auto ring_count = reader.Read<uint32_t>();
			for (auto &ring_writer : poly_writer.WriteList(ring_count)) {
				const auto vert_count = reader.Read<uint32_t>();
				for (auto &vert_writer : ring_writer.WriteList(vert_count)) {
					vert_writer.ForEach([&](auto &dim_writer) { dim_writer.WriteValue(reader.Read<double>()); });
				}
			}
		}
	}
}

template <class V = VertexXY>
static void FromMultiPolygons(const Vector &source_vec, Vector &target_vec, idx_t row_count, idx_t result_offset) {
	auto mult_iter = source_vec.Values<VectorListType<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>>();
	auto result_data = FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		const auto mult_entry = mult_iter[row_idx];
		if (!mult_entry.IsValid()) {
			result_data.WriteNull();
			continue;
		}

		const auto poly_count = mult_entry.GetListLength();

		// byte order + type/meta + polygon count
		idx_t blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
		for (const auto poly_entry : mult_entry.GetChildValues()) {
			// polygon header (byte order + type/meta + ring count)
			blob_size += sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
			for (const auto ring_entry : poly_entry.GetChildValues()) {
				blob_size += sizeof(uint32_t) + ring_entry.GetListLength() * sizeof(V);
			}
		}

		auto &blob = result_data.WriteEmptyString(blob_size);
		FixedSizeBlobWriter writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob_size));

		const auto meta =
		    static_cast<uint32_t>(GeometryType::MULTIPOLYGON) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
		writer.Write<uint8_t>(1);
		writer.Write<uint32_t>(meta);
		writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(poly_count));

		const auto poly_meta =
		    static_cast<uint32_t>(GeometryType::POLYGON) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
		for (const auto poly_entry : mult_entry.GetChildValues()) {
			writer.Write<uint8_t>(1);
			writer.Write<uint32_t>(poly_meta);
			writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(poly_entry.GetListLength()));

			for (const auto ring_entry : poly_entry.GetChildValues()) {
				writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(ring_entry.GetListLength()));
				for (const auto vert_entry : ring_entry.GetChildValues()) {
					vert_entry.ForEach([&](const auto &v) { writer.Write<double>(v.GetValueUnsafe()); });
				}
			}
		}

		blob.Finalize();
	}
}

template <class V = VertexXY>
static void ToVectorizedFormatInternal(const Vector &source, Vector &target, idx_t count, GeometryType geom_type) {
	switch (geom_type) {
	case GeometryType::POINT:
		ToPoints<V>(source, target, count);
		break;
	case GeometryType::LINESTRING:
		ToLineStrings<V>(source, target, count);
		break;
	case GeometryType::POLYGON:
		ToPolygons<V>(source, target, count);
		break;
	case GeometryType::MULTIPOINT:
		ToMultiPoints<V>(source, target, count);
		break;
	case GeometryType::MULTILINESTRING:
		ToMultiLineStrings<V>(source, target, count);
		break;
	case GeometryType::MULTIPOLYGON:
		ToMultiPolygons<V>(source, target, count);
		break;
	default:
		throw NotImplementedException("Unsupported geometry type %d", static_cast<int>(geom_type));
	}
}

template <class V = VertexXY>
static void FromVectorizedFormatInternal(const Vector &source, Vector &target, idx_t count, GeometryType geom_type,
                                         idx_t result_offset) {
	switch (geom_type) {
	case GeometryType::POINT:
		FromPoints<V>(source, target, count, result_offset);
		break;
	case GeometryType::LINESTRING:
		FromLineStrings<V>(source, target, count, result_offset);
		break;
	case GeometryType::POLYGON:
		FromPolygons<V>(source, target, count, result_offset);
		break;
	case GeometryType::MULTIPOINT:
		FromMultiPoints<V>(source, target, count, result_offset);
		break;
	case GeometryType::MULTILINESTRING:
		FromMultiLineStrings<V>(source, target, count, result_offset);
		break;
	case GeometryType::MULTIPOLYGON:
		FromMultiPolygons<V>(source, target, count, result_offset);
		break;
	default:
		throw NotImplementedException("Unsupported geometry type %d", static_cast<int>(geom_type));
	}
}

} // namespace duckdb
