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
#include "fast_float/fast_float.h"
#include "fmt/compile.h"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <array>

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

void ToStringRecursive(WKBReader &reader, TextWriter &writer, idx_t depth, bool parent_has_z, bool parent_has_m) {
	StackDepth::Check();

	// Read the byte order (should always be 1 for little-endian)
	auto byte_order = reader.Read<uint8_t>();
	if (byte_order != 1) {
		throw InvalidInputException("Unsupported byte order %d in WKB", byte_order);
	}

	const auto meta = reader.Read<uint32_t>();
	const auto type = static_cast<GeometryType>((meta & 0x0000FFFF) % 1000);
	const auto flag = (meta & 0x0000FFFF) / 1000;
	const auto has_z = (flag & 0x01) != 0;
	const auto has_m = (flag & 0x02) != 0;

	if ((depth != 0) && ((parent_has_z != has_z) || (parent_has_m != has_m))) {
		throw InvalidInputException("Geometry has inconsistent Z/M dimensions, starting at position %zu",
		                            reader.GetPosition());
	}

	const uint32_t dims = 2 + (has_z ? 1 : 0) + (has_m ? 1 : 0);
	static constexpr std::string_view FLAGS[] = {" ", " Z ", " M ", " ZM "};
	const auto flag_str = FLAGS[(has_z ? 1 : 0) + (has_m ? 2 : 0)];

	switch (type) {
	case GeometryType::POINT: {
		writer.Write("POINT");
		writer.Write(flag_str);

		double vert[4] = {0, 0, 0, 0};
		auto all_nan = true;
		for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
			vert[d_idx] = reader.Read<double>();
			all_nan &= std::isnan(vert[d_idx]);
		}
		if (all_nan) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
			if (d_idx > 0) {
				writer.Write(' ');
			}
			writer.Write(vert[d_idx]);
		}
		writer.Write(')');
	} break;
	case GeometryType::LINESTRING: {
		writer.Write("LINESTRING");
		;
		writer.Write(flag_str);
		const auto vert_count = reader.Read<uint32_t>();
		if (vert_count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
			if (vert_idx > 0) {
				writer.Write(", ");
			}
			for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
				if (d_idx > 0) {
					writer.Write(' ');
				}
				auto value = reader.Read<double>();
				writer.Write(value);
			}
		}
		writer.Write(')');
	} break;
	case GeometryType::POLYGON: {
		writer.Write("POLYGON");
		writer.Write(flag_str);
		const auto ring_count = reader.Read<uint32_t>();
		if (ring_count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t ring_idx = 0; ring_idx < ring_count; ring_idx++) {
			if (ring_idx > 0) {
				writer.Write(", ");
			}
			const auto vert_count = reader.Read<uint32_t>();
			if (vert_count == 0) {
				writer.Write("EMPTY");
				continue;
			}
			writer.Write('(');
			for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
				if (vert_idx > 0) {
					writer.Write(", ");
				}
				for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
					if (d_idx > 0) {
						writer.Write(' ');
					}
					auto value = reader.Read<double>();
					writer.Write(value);
				}
			}
			writer.Write(')');
		}
		writer.Write(')');
	} break;
	case GeometryType::MULTIPOINT: {
		writer.Write("MULTIPOINT");
		writer.Write(flag_str);
		const auto part_count = reader.Read<uint32_t>();
		if (part_count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t part_idx = 0; part_idx < part_count; part_idx++) {
			const auto part_byte_order = reader.Read<uint8_t>();
			if (part_byte_order != 1) {
				throw InvalidInputException("Unsupported byte order %d in WKB", part_byte_order);
			}
			const auto part_meta = reader.Read<uint32_t>();
			const auto part_type = static_cast<GeometryType>((part_meta & 0x0000FFFF) % 1000);
			const auto part_flag = (part_meta & 0x0000FFFF) / 1000;
			const auto part_has_z = (part_flag & 0x01) != 0;
			const auto part_has_m = (part_flag & 0x02) != 0;

			if (part_type != GeometryType::POINT) {
				throw InvalidInputException("Expected POINT in MULTIPOINT but got %d", static_cast<int>(part_type));
			}

			if ((has_z != part_has_z) || (has_m != part_has_m)) {
				throw InvalidInputException(
				    "Geometry has inconsistent Z/M dimensions in MULTIPOINT, starting at position %zu",
				    reader.GetPosition());
			}
			if (part_idx > 0) {
				writer.Write(", ");
			}
			double vert[4] = {0, 0, 0, 0};
			auto all_nan = true;
			for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
				vert[d_idx] = reader.Read<double>();
				all_nan &= std::isnan(vert[d_idx]);
			}
			if (all_nan) {
				writer.Write("EMPTY");
				continue;
			}
			// writer.Write('(');
			for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
				if (d_idx > 0) {
					writer.Write(' ');
				}
				writer.Write(vert[d_idx]);
			}
			// writer.Write(')');
		}
		writer.Write(')');

	} break;
	case GeometryType::MULTILINESTRING: {
		writer.Write("MULTILINESTRING");
		writer.Write(flag_str);
		const auto part_count = reader.Read<uint32_t>();
		if (part_count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t part_idx = 0; part_idx < part_count; part_idx++) {
			const auto part_byte_order = reader.Read<uint8_t>();
			if (part_byte_order != 1) {
				throw InvalidInputException("Unsupported byte order %d in WKB", part_byte_order);
			}
			const auto part_meta = reader.Read<uint32_t>();
			const auto part_type = static_cast<GeometryType>((part_meta & 0x0000FFFF) % 1000);
			const auto part_flag = (part_meta & 0x0000FFFF) / 1000;
			const auto part_has_z = (part_flag & 0x01) != 0;
			const auto part_has_m = (part_flag & 0x02) != 0;

			if (part_type != GeometryType::LINESTRING) {
				throw InvalidInputException("Expected LINESTRING in MULTILINESTRING but got %d",
				                            static_cast<int>(part_type));
			}
			if ((has_z != part_has_z) || (has_m != part_has_m)) {
				throw InvalidInputException(
				    "Geometry has inconsistent Z/M dimensions in MULTILINESTRING, starting at position %zu",
				    reader.GetPosition());
			}
			if (part_idx > 0) {
				writer.Write(", ");
			}
			const auto vert_count = reader.Read<uint32_t>();
			if (vert_count == 0) {
				writer.Write("EMPTY");
				continue;
			}
			writer.Write('(');
			for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
				if (vert_idx > 0) {
					writer.Write(", ");
				}
				for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
					if (d_idx > 0) {
						writer.Write(' ');
					}
					auto value = reader.Read<double>();
					writer.Write(value);
				}
			}
			writer.Write(')');
		}
		writer.Write(')');
	} break;
	case GeometryType::MULTIPOLYGON: {
		writer.Write("MULTIPOLYGON");
		writer.Write(flag_str);
		const auto part_count = reader.Read<uint32_t>();
		if (part_count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t part_idx = 0; part_idx < part_count; part_idx++) {
			if (part_idx > 0) {
				writer.Write(", ");
			}

			const auto part_byte_order = reader.Read<uint8_t>();
			if (part_byte_order != 1) {
				throw InvalidInputException("Unsupported byte order %d in WKB", part_byte_order);
			}
			const auto part_meta = reader.Read<uint32_t>();
			const auto part_type = static_cast<GeometryType>((part_meta & 0x0000FFFF) % 1000);
			const auto part_flag = (part_meta & 0x0000FFFF) / 1000;
			const auto part_has_z = (part_flag & 0x01) != 0;
			const auto part_has_m = (part_flag & 0x02) != 0;
			if (part_type != GeometryType::POLYGON) {
				throw InvalidInputException("Expected POLYGON in MULTIPOLYGON but got %d", static_cast<int>(part_type));
			}
			if ((has_z != part_has_z) || (has_m != part_has_m)) {
				throw InvalidInputException(
				    "Geometry has inconsistent Z/M dimensions in MULTIPOLYGON, starting at position %zu",
				    reader.GetPosition());
			}

			const auto ring_count = reader.Read<uint32_t>();
			if (ring_count == 0) {
				writer.Write("EMPTY");
				continue;
			}
			writer.Write('(');
			for (uint32_t ring_idx = 0; ring_idx < ring_count; ring_idx++) {
				if (ring_idx > 0) {
					writer.Write(", ");
				}
				const auto vert_count = reader.Read<uint32_t>();
				if (vert_count == 0) {
					writer.Write("EMPTY");
					continue;
				}
				writer.Write('(');
				for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
					if (vert_idx > 0) {
						writer.Write(", ");
					}
					for (uint32_t d_idx = 0; d_idx < dims; d_idx++) {
						if (d_idx > 0) {
							writer.Write(' ');
						}
						auto value = reader.Read<double>();
						writer.Write(value);
					}
				}
				writer.Write(')');
			}
			writer.Write(')');
		}
		writer.Write(')');
	} break;
	case GeometryType::GEOMETRYCOLLECTION: {
		writer.Write("GEOMETRYCOLLECTION");
		writer.Write(flag_str);
		const auto part_count = reader.Read<uint32_t>();
		if (part_count == 0) {
			writer.Write("EMPTY");
			return;
		}
		writer.Write('(');
		for (uint32_t part_idx = 0; part_idx < part_count; part_idx++) {
			if (part_idx > 0) {
				writer.Write(", ");
			}
			// Recursively parse the geometry inside the collection
			ToStringRecursive(reader, writer, depth + 1, has_z, has_m);
		}
		writer.Write(')');
	} break;
	default:
		throw InvalidInputException("Unsupported geometry type %d in WKB", static_cast<int>(type));
	}
}

struct WKBAnalysis {
	uint32_t size = 0;
	bool any_be = false;
	bool any_z = false;
	bool any_m = false;
	bool any_unknown = false;
	bool any_ewkb = false;
	bool has_trailing_data = false;
};

WKBAnalysis AnalyzeWKB(WKBReader &reader) {
	WKBAnalysis result;
	// Collection children are complete WKB objects embedded in the root object.
	uint64_t geometries_remaining = 1;

	while (geometries_remaining > 0) {
		geometries_remaining--;
		const auto le = reader.Read<uint8_t>() == 1;

		const auto meta = reader.Read<uint32_t>(le);
		const auto type_id = (meta & 0x0000FFFF) % 1000;
		const auto flag_id = (meta & 0x0000FFFF) / 1000;

		// Extended WKB detection
		const auto has_extz = (meta & 0x80000000) != 0;
		const auto has_extm = (meta & 0x40000000) != 0;
		const auto has_srid = (meta & 0x20000000) != 0;

		const auto has_z = ((flag_id & 0x01) != 0) || has_extz;
		const auto has_m = ((flag_id & 0x02) != 0) || has_extm;

		if (has_srid) {
			result.any_ewkb = true;
			reader.Skip(sizeof(uint32_t)); // Skip SRID
			                               // Do not include SRID in the size
		}

		if (has_extz || has_extm || has_srid) {
			// EWKB flags are set
			result.any_ewkb = true;
		}

		const auto v_size = (2 + (has_z ? 1 : 0) + (has_m ? 1 : 0)) * sizeof(double);

		result.any_z |= has_z;
		result.any_m |= has_m;
		result.any_be |= !le;

		result.size += sizeof(uint8_t) + sizeof(uint32_t); // Byte order + type/meta

		switch (type_id) {
		case 1: { // POINT
			reader.Skip(v_size);
			result.size += v_size;
		} break;
		case 2: { // LINESTRING
			const auto vert_count = reader.Read<uint32_t>(le);
			reader.Skip(vert_count * v_size);
			result.size += sizeof(uint32_t) + vert_count * v_size;
		} break;
		case 3: { // POLYGON
			const auto ring_count = reader.Read<uint32_t>(le);
			result.size += sizeof(uint32_t);
			for (uint32_t ring_idx = 0; ring_idx < ring_count; ring_idx++) {
				const auto vert_count = reader.Read<uint32_t>(le);
				reader.Skip(vert_count * v_size);
				result.size += sizeof(uint32_t) + vert_count * v_size;
			}
		} break;
		case 4:   // MULTIPOINT
		case 5:   // MULTILINESTRING
		case 6:   // MULTIPOLYGON
		case 7: { // GEOMETRYCOLLECTION
			const auto part_count = reader.Read<uint32_t>(le);
			geometries_remaining += part_count;
			result.size += sizeof(uint32_t); // part count
		} break;
		default: {
			result.any_unknown = true;
			return result;
		}
		}
	}
	result.has_trailing_data = !reader.IsAtEnd();
	return result;
}

void ConvertWKB(WKBReader &reader, FixedSizeBlobWriter &writer) {
	while (!reader.IsAtEnd()) {
		const auto le = reader.Read<uint8_t>() == 1;
		const auto meta = reader.Read<uint32_t>(le);
		const auto type_id = (meta & 0x0000FFFF) % 1000;
		const auto flag_id = (meta & 0x0000FFFF) / 1000;

		// Extended WKB detection
		const auto has_extz = (meta & 0x80000000) != 0;
		const auto has_extm = (meta & 0x40000000) != 0;
		const auto has_srid = (meta & 0x20000000) != 0;

		const auto has_z = ((flag_id & 0x01) != 0) || has_extz;
		const auto has_m = ((flag_id & 0x02) != 0) || has_extm;

		if (has_srid) {
			reader.Skip(sizeof(uint32_t)); // Skip SRID
		}

		const auto v_width = static_cast<uint32_t>((2 + (has_z ? 1 : 0) + (has_m ? 1 : 0)));

		writer.Write<uint8_t>(1);                                          // Always write LE
		writer.Write<uint32_t>(type_id + (1000 * has_z) + (2000 * has_m)); // Write meta

		switch (type_id) {
		case 1: { // POINT
			for (uint32_t d_idx = 0; d_idx < v_width; d_idx++) {
				auto value = reader.Read<double>(le);
				writer.Write<double>(value);
			}
		} break;
		case 2: { // LINESTRING
			const auto vert_count = reader.Read<uint32_t>(le);
			writer.Write<uint32_t>(vert_count);
			for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
				for (uint32_t d_idx = 0; d_idx < v_width; d_idx++) {
					auto value = reader.Read<double>(le);
					writer.Write<double>(value);
				}
			}
		} break;
		case 3: { // POLYGON
			const auto ring_count = reader.Read<uint32_t>(le);
			writer.Write<uint32_t>(ring_count);
			for (uint32_t ring_idx = 0; ring_idx < ring_count; ring_idx++) {
				const auto vert_count = reader.Read<uint32_t>(le);
				writer.Write<uint32_t>(vert_count);
				for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
					for (uint32_t d_idx = 0; d_idx < v_width; d_idx++) {
						auto value = reader.Read<double>(le);
						writer.Write<double>(value);
					}
				}
			}
		} break;
		case 4:   // MULTIPOINT
		case 5:   // MULTILINESTRING
		case 6:   // MULTIPOLYGON
		case 7: { // GEOMETRYCOLLECTION
			const auto part_count = reader.Read<uint32_t>(le);
			writer.Write<uint32_t>(part_count);
		} break;
		default:
			D_ASSERT(false);
			break;
		}
	}
}

} // namespace

} // namespace duckdb

//----------------------------------------------------------------------------------------------------------------------
// Public interface
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {

static bool ReadWKB(const string_t &wkb, string_t &result, StringHeap &heap, bool strict, bool wkb_in_heap) {
	WKBReader reader(wkb.GetData(), static_cast<uint32_t>(wkb.GetSize()));

	WKBAnalysis analysis;
	try {
		analysis = AnalyzeWKB(reader);
	} catch (InvalidInputException &) {
		// Truncated input (e.g. a collection declaring more children than are present) must
		// uphold the non-strict contract: report failure instead of throwing.
		if (strict) {
			throw;
		}
		return false;
	}
	if (analysis.has_trailing_data) {
		if (strict) {
			throw InvalidInputException("Unexpected trailing data at position %zu", reader.GetPosition());
		}
		return false;
	}
	if (analysis.any_unknown) {
		if (strict) {
			throw InvalidInputException("Unsupported geometry type in WKB");
		}
		return false;
	}

	if (analysis.any_be || analysis.any_ewkb) {
		reader.Reset();
		// Make a new WKB with all LE
		auto blob = heap.EmptyString(analysis.size);
		FixedSizeBlobWriter writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob.GetSize()));
		ConvertWKB(reader, writer);
		blob.Finalize();
		result = blob;
		return true;
	}

	result = wkb_in_heap ? wkb : heap.CopyBlob(wkb);
	return true;
}

bool Geometry::FromBinary(const string_t &wkb, string_t &result, StringHeap &heap, bool strict) {
	return ReadWKB(wkb, result, heap, strict, false);
}

bool Geometry::FromBinary(const Vector &source, Vector &result, idx_t count, bool strict) {
	auto &heap = StringVector::GetStringHeap(result);
	if (strict) {
		UnaryExecutor::Execute<string_t, string_t>(source, result, count, [&](const string_t &wkb) {
			string_t geom;
			FromBinary(wkb, geom, heap, true);
			return geom;
		});
		return true;
	}

	auto all_ok = true;
	UnaryExecutor::Execute<string_t, string_t>(source, result, count, [&](const string_t &wkb) -> std::optional<string_t> {
		string_t geom;
		if (!FromBinary(wkb, geom, heap, false)) {
			all_ok = false;
			return std::nullopt;
		}
		return geom;
	});
	return all_ok;
}

void Geometry::ToBinary(const Vector &source, Vector &result) {
	// We are currently using WKB internally, so just copy as-is!
	result.Reinterpret(source);
}

//! Returns false if the text is not valid WKT, the error is recorded in the reader
static bool TryParseWKT(TextReader &reader, string_t &result, StringHeap &heap, bool &trailing_text) {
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

static bool TryParseHexWKB(const string_t &text, string_t &result, StringHeap &heap) {
	if (text.GetSize() % 2 != 0) {
		return false;
	}
	auto wkb = heap.EmptyString(text.GetSize() / 2);
	const auto hex = text.GetData();
	const auto out = wkb.GetDataWriteable();
	for (idx_t i = 0; i < wkb.GetSize(); i++) {
		if (!absl::IsHexDigit(hex[2 * i]) || !absl::IsHexDigit(hex[2 * i + 1])) {
			return false;
		}
		out[i] = static_cast<char>(absl::HexDigitValue(hex[2 * i]) << 4 | absl::HexDigitValue(hex[2 * i + 1]));
	}
	wkb.Finalize();
	return ReadWKB(wkb, result, heap, false, true);
}

static bool TryParseText(const string_t &text, TextReader &reader, string_t &result, StringHeap &heap,
                         bool &trailing_text) {
	if (text.GetSize() > 0 && text.GetData()[0] == '0') {
		trailing_text = false;
		return TryParseHexWKB(text, result, heap) || reader.SetError("Invalid hexadecimal WKB");
	}
	return TryParseWKT(reader, result, heap, trailing_text);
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
	WKBReader reader(geom.GetData(), static_cast<uint32_t>(geom.GetSize()));
	TextWriter writer(out);
	ToStringRecursive(reader, writer, 0, false, false);
	return writer.End();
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

static void UnknownIfOnlyNan(double &min, double &max) {
	if (min > max) {
		min = GeometryExtent::UNKNOWN_MIN;
		max = GeometryExtent::UNKNOWN_MAX;
	}
}

template <class VERTEX_TYPE>
IRS_NO_INLINE static void MergeAxesOfNan(const_data_ptr_t ptr, uint32_t vert_count, GeometryExtent &extent) {
	auto part = GeometryExtent::Empty();
	for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
		part.Extend(LoadLE<VERTEX_TYPE>(ptr + vert_idx * sizeof(VERTEX_TYPE)));
	}
	UnknownIfOnlyNan(part.x_min, part.x_max);
	UnknownIfOnlyNan(part.y_min, part.y_max);
	if constexpr (VERTEX_TYPE::HAS_Z) {
		UnknownIfOnlyNan(part.z_min, part.z_max);
	}
	if constexpr (VERTEX_TYPE::HAS_M) {
		UnknownIfOnlyNan(part.m_min, part.m_max);
	}
	extent.Merge(part);
}

template <class VERTEX_TYPE = VertexXY>
static uint32_t ParseVerticesInternal(WKBReader &reader, GeometryExtent &extent, uint32_t vert_count, bool check_nan) {
	uint32_t count = 0;

	// Issue a single .Reserve() for all vertices, to minimize bounds checking overhead
	const auto ptr = const_data_ptr_cast(reader.Reserve(vert_count * sizeof(VERTEX_TYPE)));
	for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
		const auto vertex = LoadLE<VERTEX_TYPE>(ptr + vert_idx * sizeof(VERTEX_TYPE));
		if (check_nan && vertex.AllNan()) {
			continue;
		}

		extent.Extend(vertex);
		count++;
	}
	if (count != 0) {
		const auto first = LoadLE<VERTEX_TYPE>(ptr);
		bool nan = std::isunordered(first.x, first.y);
		if constexpr (VERTEX_TYPE::HAS_Z) {
			nan |= std::isnan(first.z);
		}
		if constexpr (VERTEX_TYPE::HAS_M) {
			nan |= std::isnan(first.m);
		}
		if (nan) [[unlikely]] {
			MergeAxesOfNan<VERTEX_TYPE>(ptr, vert_count, extent);
		}
	}
	return count;
}

static uint32_t ParseVertices(WKBReader &reader, GeometryExtent &extent, uint32_t vert_count, VertexType type,
                              bool check_nan) {
	switch (type) {
	case VertexType::XY:
		return ParseVerticesInternal<VertexXY>(reader, extent, vert_count, check_nan);
	case VertexType::XYZ:
		return ParseVerticesInternal<VertexXYZ>(reader, extent, vert_count, check_nan);
	case VertexType::XYM:
		return ParseVerticesInternal<VertexXYM>(reader, extent, vert_count, check_nan);
	case VertexType::XYZM:
		return ParseVerticesInternal<VertexXYZM>(reader, extent, vert_count, check_nan);
	default:
		throw InvalidInputException("Unsupported vertex type %d in WKB", static_cast<int>(type));
	}
}

uint32_t Geometry::GetExtent(const string_t &wkb, GeometryExtent &extent) {
	bool has_any_empty = false;
	return GetExtent(wkb, extent, has_any_empty);
}

uint32_t Geometry::GetExtent(const string_t &wkb, GeometryExtent &extent, bool &has_any_empty) {
	WKBReader reader(wkb.GetData(), static_cast<uint32_t>(wkb.GetSize()));

	uint32_t vertex_count = 0;

	while (!reader.IsAtEnd()) {
		const auto byte_order = reader.Read<uint8_t>();
		if (byte_order != 1) {
			throw InvalidInputException("Unsupported byte order %d in WKB", byte_order);
		}
		const auto meta = reader.Read<uint32_t>();
		const auto type_id = (meta & 0x0000FFFF) % 1000;
		const auto flag_id = (meta & 0x0000FFFF) / 1000;
		if (type_id < 1 || type_id > 7) {
			throw InvalidInputException("Unsupported geometry type %d in WKB", type_id);
		}
		if (flag_id > 3) {
			throw InvalidInputException("Unsupported geometry flag %d in WKB", flag_id);
		}
		const auto geom_type = static_cast<GeometryType>(type_id);
		const auto vert_type = static_cast<VertexType>(flag_id);

		switch (geom_type) {
		case GeometryType::POINT: {
			const auto parsed_count = ParseVertices(reader, extent, 1, vert_type, true);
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
			vertex_count += ParseVertices(reader, extent, vert_count, vert_type, false);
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
				vertex_count += ParseVertices(reader, extent, vert_count, vert_type, false);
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

//----------------------------------------------------------------------------------------------------------------------
// Shredding
//----------------------------------------------------------------------------------------------------------------------

namespace {

constexpr idx_t kWkbHeaderSize = sizeof(uint8_t) + sizeof(uint32_t);
constexpr idx_t kMaxListLevels = 3;

consteval idx_t ListLevels(GeometryType type) {
	switch (type) {
	case GeometryType::LINESTRING:
	case GeometryType::MULTIPOINT:
		return 1;
	case GeometryType::POLYGON:
	case GeometryType::MULTILINESTRING:
		return 2;
	case GeometryType::MULTIPOLYGON:
		return 3;
	default:
		return 0;
	}
}

consteval GeometryType PartOf(GeometryType type) {
	switch (type) {
	case GeometryType::MULTIPOINT:
		return GeometryType::POINT;
	case GeometryType::MULTILINESTRING:
		return GeometryType::LINESTRING;
	case GeometryType::MULTIPOLYGON:
		return GeometryType::POLYGON;
	default:
		return GeometryType::INVALID;
	}
}

template <typename V, GeometryType TYPE>
constexpr uint32_t kWkbMeta = static_cast<uint32_t>(TYPE) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

struct ListSizes {
	template <idx_t LEVEL>
	void List(uint32_t count) {
		sizes[LEVEL] += count;
	}
	void Vertices(const_data_ptr_t, uint32_t) {
	}

	std::array<idx_t, kMaxListLevels> sizes {};
};

template <typename V>
struct NumberArrays {
	template <idx_t LEVEL>
	void List(uint32_t count) {
		lists[LEVEL][rows[LEVEL]++] = list_entry_t(sizes[LEVEL], count);
		sizes[LEVEL] += count;
	}
	void Vertices(const_data_ptr_t source, uint32_t count) {
		const auto to = axes;
		const auto first = vertices;
		for (idx_t i = 0; i < count; i++) {
			for (idx_t axis = 0; axis < V::WIDTH; axis++) {
				to[axis][first + i] = Load<double>(source + (i * V::WIDTH + axis) * sizeof(double));
			}
		}
		vertices += count;
	}

	std::array<list_entry_t *, kMaxListLevels> lists {};
	std::array<idx_t, kMaxListLevels> rows {};
	std::array<idx_t, kMaxListLevels> sizes {};
	std::array<double *, V::WIDTH> axes {};
	idx_t vertices = 0;
};

template <typename V>
class ShapeWalker {
public:
	explicit ShapeWalker(const string_t &blob)
	    : _pos(const_data_ptr_cast(blob.GetData())), _end(_pos + blob.GetSize()) {
	}

	template <GeometryType TYPE, typename OUT>
	bool Walk(OUT &out) {
		return Shape<TYPE, 0>(out) && _pos == _end;
	}

private:
	template <GeometryType TYPE, idx_t LEVEL, typename OUT>
	bool Shape(OUT &out) {
		if (!Fits(1, kWkbHeaderSize) || Load<uint8_t>(_pos) != 1 ||
		    Load<uint32_t>(_pos + sizeof(uint8_t)) != kWkbMeta<V, TYPE>) {
			return false;
		}
		_pos += kWkbHeaderSize;
		if constexpr (TYPE == GeometryType::POINT) {
			if (!Fits(1, sizeof(V)) || Load<V>(_pos).AllNan()) {
				return false;
			}
			Vertices(1, out);
			return true;
		} else if constexpr (TYPE == GeometryType::LINESTRING) {
			return Line<LEVEL>(out);
		} else {
			uint32_t parts;
			if (!Count(parts)) {
				return false;
			}
			out.template List<LEVEL>(parts);
			for (uint32_t part = 0; part < parts; part++) {
				if constexpr (TYPE == GeometryType::POLYGON) {
					if (!Line<LEVEL + 1>(out)) {
						return false;
					}
				} else if (!Shape<PartOf(TYPE), LEVEL + 1>(out)) {
					return false;
				}
			}
			return true;
		}
	}

	template <idx_t LEVEL, typename OUT>
	bool Line(OUT &out) {
		uint32_t count;
		if (!Count(count) || !Fits(count, sizeof(V))) {
			return false;
		}
		out.template List<LEVEL>(count);
		Vertices(count, out);
		return true;
	}

	template <typename OUT>
	void Vertices(uint32_t count, OUT &out) {
		out.Vertices(_pos, count);
		_pos += count * sizeof(V);
	}

	bool Count(uint32_t &count) {
		if (!Fits(1, sizeof(uint32_t))) {
			return false;
		}
		count = Load<uint32_t>(_pos);
		_pos += sizeof(uint32_t);
		return count != 0;
	}

	bool Fits(idx_t count, idx_t size) const {
		return count <= static_cast<idx_t>(_end - _pos) / size;
	}

	const_data_ptr_t _pos;
	const_data_ptr_t _end;
};

template <typename V, GeometryType TYPE>
bool ToNumbers(const Vector &source, Vector &target, idx_t count) {
	static constexpr auto kLevels = ListLevels(TYPE);
	const auto blobs = source.Values<string_t>();
	ListSizes sizes;
	if constexpr (kLevels != 0) {
		for (idx_t row = 0; row < count; row++) {
			const auto blob = blobs[row];
			if (blob.IsValid() && !ShapeWalker<V>(blob.GetValue()).template Walk<TYPE>(sizes)) {
				return false;
			}
		}
	}
	FlatVector::SetSize(target, count);
	NumberArrays<V> numbers;
	auto *vector = &target;
	for (idx_t level = 0; level < kLevels; level++) {
		ListVector::Reserve(*vector, sizes.sizes[level]);
		ListVector::SetListSize(*vector, sizes.sizes[level]);
		numbers.lists[level] = FlatVector::GetDataMutable<list_entry_t>(*vector);
		vector = &ListVector::GetChildMutable(*vector);
	}
	auto &axes = StructVector::GetEntries(*vector);
	for (idx_t axis = 0; axis < V::WIDTH; axis++) {
		numbers.axes[axis] = FlatVector::GetDataMutable<double>(axes[axis]);
	}
	for (idx_t row = 0; row < count; row++) {
		const auto blob = blobs[row];
		if (blob.IsValid()) {
			if (!ShapeWalker<V>(blob.GetValue()).template Walk<TYPE>(numbers)) {
				return false;
			}
			continue;
		}
		FlatVector::SetNull(target, row, true);
		if constexpr (kLevels == 0) {
			numbers.vertices++;
		} else {
			numbers.template List<0>(0);
		}
	}
	return true;
}

VectorWriter<string_t> RowWriter(Vector &target, idx_t count, idx_t offset) {
	if (target.size() < offset + count) {
		FlatVector::SetSize(target, offset + count);
	}
	auto &validity = FlatVector::ValidityMutable(target);
	if (validity.CanHaveNull()) {
		for (idx_t row = offset; row < offset + count; row++) {
			validity.SetValid(row);
		}
	}
	return VectorWriter<string_t>(target, count, offset);
}

template <typename V>
class ShapeWriter {
public:
	ShapeWriter(const Vector &source, const UnifiedVectorFormat &rows, idx_t levels) {
		const auto *vector = &source;
		for (idx_t level = 0; level < levels; level++) {
			_lists[level] = level == 0 ? UnifiedVectorFormat::GetData<list_entry_t>(rows)
			                           : FlatVector::GetData<list_entry_t>(*vector);
			vector = &ListVector::GetChild(*vector);
			vector->Flatten();
		}
		const auto &axes = StructVector::GetEntries(*vector);
		for (idx_t axis = 0; axis < V::WIDTH; axis++) {
			_axes[axis] = FlatVector::GetData<double>(axes[axis]);
		}
	}

	template <GeometryType TYPE, idx_t LEVEL = 0>
	idx_t Size(idx_t at) const {
		if constexpr (TYPE == GeometryType::POINT) {
			return kWkbHeaderSize + sizeof(V);
		} else if constexpr (TYPE == GeometryType::LINESTRING) {
			return kWkbHeaderSize + LineSize(_lists[LEVEL][at]);
		} else {
			const auto parts = _lists[LEVEL][at];
			auto size = kWkbHeaderSize + sizeof(uint32_t);
			for (idx_t part = parts.offset; part < parts.offset + parts.length; part++) {
				if constexpr (TYPE == GeometryType::POLYGON) {
					size += LineSize(_lists[LEVEL + 1][part]);
				} else {
					size += Size<PartOf(TYPE), LEVEL + 1>(part);
				}
			}
			return size;
		}
	}

	template <GeometryType TYPE, idx_t LEVEL = 0>
	data_ptr_t Write(idx_t at, data_ptr_t out) const {
		Store<uint64_t>(uint64_t {kWkbMeta<V, TYPE>} << 8 | 1, out);
		out += kWkbHeaderSize;
		if constexpr (TYPE == GeometryType::POINT) {
			return Vertices(at, 1, out);
		} else if constexpr (TYPE == GeometryType::LINESTRING) {
			return Line(_lists[LEVEL][at], out);
		} else {
			const auto parts = _lists[LEVEL][at];
			out = Count(parts, out);
			for (idx_t part = parts.offset; part < parts.offset + parts.length; part++) {
				if constexpr (TYPE == GeometryType::POLYGON) {
					out = Line(_lists[LEVEL + 1][part], out);
				} else {
					out = Write<PartOf(TYPE), LEVEL + 1>(part, out);
				}
			}
			return out;
		}
	}

private:
	static idx_t LineSize(const list_entry_t &line) {
		return sizeof(uint32_t) + line.length * sizeof(V);
	}

	static data_ptr_t Count(const list_entry_t &list, data_ptr_t out) {
		Store<uint32_t>(static_cast<uint32_t>(list.length), out);
		return out + sizeof(uint32_t);
	}

	data_ptr_t Line(const list_entry_t &line, data_ptr_t out) const {
		return Vertices(line.offset, line.length, Count(line, out));
	}

	data_ptr_t Vertices(idx_t first, idx_t count, data_ptr_t out) const {
		const auto from = _axes;
		for (idx_t i = 0; i < count; i++) {
			for (idx_t axis = 0; axis < V::WIDTH; axis++) {
				Store<double>(from[axis][first + i], out + (i * V::WIDTH + axis) * sizeof(double));
			}
		}
		return out + count * sizeof(V);
	}

	std::array<const list_entry_t *, kMaxListLevels> _lists {};
	std::array<const double *, V::WIDTH> _axes {};
};

template <typename V, GeometryType TYPE>
void FromNumbers(const Vector &source, Vector &target, idx_t count, idx_t offset) {
	static constexpr auto kLevels = ListLevels(TYPE);
	if constexpr (kLevels == 0) {
		source.Flatten();
	}
	UnifiedVectorFormat rows;
	source.ToUnifiedFormat(rows);
	const ShapeWriter<V> shapes(source, rows, kLevels);
	idx_t size = 0;
	for (idx_t row = 0; row < count; row++) {
		const auto at = rows.sel->get_index(row);
		if (rows.validity.RowIsValid(at)) {
			size += shapes.template Size<TYPE>(at);
		}
	}
	auto blobs = RowWriter(target, count, offset);
	auto out = blobs.GetHeap().GetAllocator().Allocate(size);
	for (idx_t row = 0; row < count; row++) {
		const auto at = rows.sel->get_index(row);
		if (!rows.validity.RowIsValid(at)) {
			blobs.WriteNull();
			continue;
		}
		const auto end = shapes.template Write<TYPE>(at, out);
		blobs.WriteStringRef(string_t(const_char_ptr_cast(out), static_cast<uint32_t>(end - out)));
		out = end;
	}
}

} // namespace

template <class V = VertexXY>
static bool ToVectorizedFormatInternal(const Vector &source, Vector &target, idx_t count, GeometryType geom_type) {
	switch (geom_type) {
	case GeometryType::POINT:
		return ToNumbers<V, GeometryType::POINT>(source, target, count);
	case GeometryType::LINESTRING:
		return ToNumbers<V, GeometryType::LINESTRING>(source, target, count);
	case GeometryType::POLYGON:
		return ToNumbers<V, GeometryType::POLYGON>(source, target, count);
	case GeometryType::MULTIPOINT:
		return ToNumbers<V, GeometryType::MULTIPOINT>(source, target, count);
	case GeometryType::MULTILINESTRING:
		return ToNumbers<V, GeometryType::MULTILINESTRING>(source, target, count);
	case GeometryType::MULTIPOLYGON:
		return ToNumbers<V, GeometryType::MULTIPOLYGON>(source, target, count);
	default:
		throw NotImplementedException("Unsupported geometry type %d", static_cast<int>(geom_type));
	}
}

template <class V = VertexXY>
static void FromVectorizedFormatInternal(const Vector &source, Vector &target, idx_t count, GeometryType geom_type,
                                         idx_t result_offset) {
	switch (geom_type) {
	case GeometryType::POINT:
		FromNumbers<V, GeometryType::POINT>(source, target, count, result_offset);
		break;
	case GeometryType::LINESTRING:
		FromNumbers<V, GeometryType::LINESTRING>(source, target, count, result_offset);
		break;
	case GeometryType::POLYGON:
		FromNumbers<V, GeometryType::POLYGON>(source, target, count, result_offset);
		break;
	case GeometryType::MULTIPOINT:
		FromNumbers<V, GeometryType::MULTIPOINT>(source, target, count, result_offset);
		break;
	case GeometryType::MULTILINESTRING:
		FromNumbers<V, GeometryType::MULTILINESTRING>(source, target, count, result_offset);
		break;
	case GeometryType::MULTIPOLYGON:
		FromNumbers<V, GeometryType::MULTIPOLYGON>(source, target, count, result_offset);
		break;
	default:
		throw NotImplementedException("Unsupported geometry type %d", static_cast<int>(geom_type));
	}
}

bool Geometry::TryToVectorizedFormat(const Vector &source, Vector &target, idx_t count, GeometryType geom_type,
                                     VertexType vert_type) {
	switch (vert_type) {
	case VertexType::XY:
		return ToVectorizedFormatInternal<VertexXY>(source, target, count, geom_type);
	case VertexType::XYZ:
		return ToVectorizedFormatInternal<VertexXYZ>(source, target, count, geom_type);
	case VertexType::XYM:
		return ToVectorizedFormatInternal<VertexXYM>(source, target, count, geom_type);
	case VertexType::XYZM:
		return ToVectorizedFormatInternal<VertexXYZM>(source, target, count, geom_type);
	default:
		throw InvalidInputException("Unsupported vertex type %d", static_cast<int>(vert_type));
	}
}

void Geometry::FromVectorizedFormat(const Vector &source, Vector &target, idx_t count, GeometryType geom_type,
                                    VertexType vert_type, idx_t result_offset) {
	switch (vert_type) {
	case VertexType::XY:
		FromVectorizedFormatInternal<VertexXY>(source, target, count, geom_type, result_offset);
		break;
	case VertexType::XYZ:
		FromVectorizedFormatInternal<VertexXYZ>(source, target, count, geom_type, result_offset);
		break;
	case VertexType::XYM:
		FromVectorizedFormatInternal<VertexXYM>(source, target, count, geom_type, result_offset);
		break;
	case VertexType::XYZM:
		FromVectorizedFormatInternal<VertexXYZM>(source, target, count, geom_type, result_offset);
		break;
	default:
		throw InvalidInputException("Unsupported vertex type %d", static_cast<int>(vert_type));
	}
}

static LogicalType GetVectorizedTypeInternal(GeometryType geom_type, LogicalType vertex_type) {
	switch (geom_type) {
	case GeometryType::POINT:
		return vertex_type;
	case GeometryType::LINESTRING:
		return LogicalType::LIST(vertex_type);
	case GeometryType::POLYGON:
		return LogicalType::LIST(LogicalType::LIST(vertex_type));
	case GeometryType::MULTIPOINT:
		return LogicalType::LIST(vertex_type);
	case GeometryType::MULTILINESTRING:
		return LogicalType::LIST(LogicalType::LIST(vertex_type));
	case GeometryType::MULTIPOLYGON:
		return LogicalType::LIST(LogicalType::LIST(LogicalType::LIST(vertex_type)));
	case GeometryType::GEOMETRYCOLLECTION:
		throw NotImplementedException("GEOMETRYCOLLECTION vectorized type not implemented");
	default:
		throw InvalidInputException("Unsupported geometry type %d", static_cast<int>(geom_type));
	}
}

LogicalType Geometry::GetVectorizedType(GeometryType geom_type, VertexType vert_type) {
	switch (vert_type) {
	case VertexType::XY: {
		auto vert = LogicalType::STRUCT({{"x", LogicalType::DOUBLE}, {"y", LogicalType::DOUBLE}});
		return GetVectorizedTypeInternal(geom_type, std::move(vert));
	}
	case VertexType::XYZ: {
		auto vert =
		    LogicalType::STRUCT({{"x", LogicalType::DOUBLE}, {"y", LogicalType::DOUBLE}, {"z", LogicalType::DOUBLE}});
		return GetVectorizedTypeInternal(geom_type, std::move(vert));
	}
	case VertexType::XYM: {
		auto vert =
		    LogicalType::STRUCT({{"x", LogicalType::DOUBLE}, {"y", LogicalType::DOUBLE}, {"m", LogicalType::DOUBLE}});
		return GetVectorizedTypeInternal(geom_type, std::move(vert));
	}
	case VertexType::XYZM: {
		auto vert = LogicalType::STRUCT({{"x", LogicalType::DOUBLE},
		                                 {"y", LogicalType::DOUBLE},
		                                 {"z", LogicalType::DOUBLE},
		                                 {"m", LogicalType::DOUBLE}});
		return GetVectorizedTypeInternal(geom_type, std::move(vert));
	}
	default:
		throw InvalidInputException("Unsupported vertex type %d", static_cast<int>(vert_type));
	}
}

} // namespace duckdb
