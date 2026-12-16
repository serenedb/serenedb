#include "iresearch/spatial/operators/spatial_operator_extension.hpp"
#if SPATIAL_USE_RTREE
#include "spatial/index/rtree/rtree_index_create_logical.hpp"
#endif
#include "iresearch/spatial/operators/spatial_join_logical.hpp"

#include "iresearch/main/database.hpp"
#include "iresearch/planner/operator_extension.hpp"

namespace duckdb {

namespace {
class SpatialOperatorExtension final : public OperatorExtension {
public:
	SpatialOperatorExtension() {
		Bind = [](ClientContext &, Binder &, OperatorExtensionInfo *, SQLStatement &) -> BoundStatement {
			// For some reason all operator extensions require this callback to be implemented
			// even though it is useless for us as we construct this operator through the optimizer instead.
			BoundStatement result;
			result.plan = nullptr;
			return result;
		};
	}

	std::string GetName() override {
		return "duckdb_spatial";
	}

	std::unique_ptr<LogicalExtensionOperator> Deserialize(Deserializer &reader) override {
		const auto operator_type = reader.ReadPropertyWithDefault<std::string>(300, "operator_type");

#if SPATIAL_USE_RTREE
		if (operator_type == LogicalCreateRTreeIndex::OPERATOR_TYPE_NAME) {
			return LogicalCreateRTreeIndex::Deserialize(reader);
		}
#endif
		if (operator_type == LogicalSpatialJoin::OPERATOR_TYPE_NAME) {
			return LogicalSpatialJoin::Deserialize(reader);
		}

		THROW_SQL_ERROR(
		    ERR_CODE(reader.CorruptInputCode()),
		    ERR_MSG("This version of the spatial extension does not support operator type '", operator_type, "!"));
	}
};

} // namespace

void RegisterSpatialOperatorExtension(DatabaseInstance &db) {
	OperatorExtension::Register(db.config, std::make_shared<SpatialOperatorExtension>());
}

} // namespace duckdb