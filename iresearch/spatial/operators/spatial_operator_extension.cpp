#include "iresearch/spatial/operators/spatial_operator_extension.hpp"
#if SPATIAL_USE_RTREE
#include "spatial/index/rtree/rtree_index_create_logical.hpp"
#endif
#include "iresearch/spatial/operators/spatial_join_logical.hpp"

namespace duckdb {

std::unique_ptr<LogicalExtensionOperator> DeserializeSpatialOperator(Deserializer &reader) {
	const auto operator_type = reader.ReadPropertyWithDefault<std::string>(300, "operator_type");

#if SPATIAL_USE_RTREE
	if (operator_type == LogicalCreateRTreeIndex::OPERATOR_TYPE_NAME) {
		return LogicalCreateRTreeIndex::Deserialize(reader);
	}
#endif
	if (operator_type == LogicalSpatialJoin::OPERATOR_TYPE_NAME) {
		return LogicalSpatialJoin::Deserialize(reader);
	}

	throw SerializationException("Unknown spatial operator type '%s'", operator_type);
}

} // namespace duckdb
