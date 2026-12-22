//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/formats/values/codecs.hpp"
#include "iresearch/types/cast/default.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/json/common.hpp"

namespace duckdb {

struct DateFormatMap;

//! Options for error handling while transforming JSON
struct JSONTransformOptions {
public:
	JSONTransformOptions();
	JSONTransformOptions(bool strict_cast, bool error_duplicate_key, bool error_missing_key, bool error_unknown_key);
	JSONTransformOptions(const JSONTransformOptions &other);
	JSONTransformOptions &operator=(const JSONTransformOptions &other);

public:
	//! Throws an error if the cast doesn't work (instead of NULL-ing it)
	bool strict_cast = false;
	//! Throws an error if there is a duplicate key (instead of ignoring it)
	bool error_duplicate_key = false;
	//! Throws an error if a key is missing (instead of NULL-ing it)
	bool error_missing_key = false;
	//! Throws an error if an object has a key we didn't know about
	bool error_unknown_key = false;

	//! Whether to delay the error when transforming (e.g., when non-strict casting or reading from file)
	bool delay_error = false;
	ValueRendering rendering = ValueRendering::NATIVE;
	//! Date format used for parsing (can be NULL)
	optional_ptr<const DateFormatMap> date_format_map = nullptr;
	//! String to store errors in
	std::string error_message;
	//! Index of the object where the error occurred
	idx_t object_index = DConstants::INVALID_INDEX;
	//! Cast parameters
	CastParameters parameters;

public:
	void Serialize(Serializer &serializer) const;
	static JSONTransformOptions Deserialize(Deserializer &deserializer);
};

struct TryParseDate {
	template <class T>
	static inline bool Operation(const StrpTimeFormat &format, const string_t &input, T &result,
	                             std::string &error_message) {
		return format.TryParseDate(input, result, error_message);
	}
};

struct TryParseTimeStamp {
	template <class T>
	static inline bool Operation(const StrpTimeFormat &format, const string_t &input, T &result,
	                             std::string &error_message) {
		return format.TryParseTimestamp(input, result, error_message);
	}
};

struct JSONTransform {
	static bool TransformStrings(Vector &string_vector, Vector &result, const idx_t count,
	                             JSONTransformOptions &options);
	static bool CastValues(Vector &source, Vector &result, const idx_t count, JSONTransformOptions &options,
	                       bool success);
	static bool ParsesFromString(const LogicalType &type);
	static bool ReadsRawNumbers(const LogicalType &type);
	static bool UsesDateFormats(const LogicalType &type, optional_ptr<const DateFormatMap> date_format_map);
};

} // namespace duckdb
