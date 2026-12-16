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
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Unsupported value '", property_value,
	                        "' for 'write.manifest.compression-codec'; supported: 'gzip'/'deflate' and "
	                        "'none'/'uncompressed'"));
}

} // namespace iceberg_avro_codec

} // namespace duckdb
