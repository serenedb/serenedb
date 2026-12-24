#include "iresearch/spatial/operators/spatial_operator_extension.hpp"

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/spatial/operators/spatial_join_logical.hpp"

namespace duckdb {

std::unique_ptr<LogicalExtensionOperator> DeserializeSpatialOperator(Deserializer &reader) {
	const auto operator_type = reader.ReadPropertyWithDefault<std::string>(300, "operator_type");
	if (operator_type == LogicalSpatialJoin::OPERATOR_TYPE_NAME) {
		return LogicalSpatialJoin::Deserialize(reader);
	}
	throw SerializationException("Unknown spatial operator type '%s'", operator_type);
}

} // namespace duckdb
