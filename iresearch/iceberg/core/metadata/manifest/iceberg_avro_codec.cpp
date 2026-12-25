#include "iresearch/iceberg/core/metadata/manifest/iceberg_avro_codec.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/match.h>

namespace duckdb {

namespace iceberg_avro_codec {

std::string ResolveAvroCodec(const std::string &property_value) {
	if (property_value.empty()) {
		return "deflate";
	}
	if (absl::EqualsIgnoreCase(property_value, "gzip") || absl::EqualsIgnoreCase(property_value, "deflate")) {
		return "deflate";
	}
	if (absl::EqualsIgnoreCase(property_value, "none") || absl::EqualsIgnoreCase(property_value, "null") ||
	    absl::EqualsIgnoreCase(property_value, "uncompressed")) {
		return "null";
	}
	throw NotImplementedException(
	    "Unsupported value '%s' for 'write.manifest.compression-codec'; supported: 'gzip'/'deflate' and "
	    "'none'/'uncompressed'",
	    property_value);
}

} // namespace iceberg_avro_codec

} // namespace duckdb
