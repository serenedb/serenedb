#include "iresearch/common/enums/catalog_type.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

// LCOV_EXCL_START
std::string_view CatalogTypeToString(CatalogType type) {
	switch (type) {
	case CatalogType::COLLATION_ENTRY:
		return "Collation";
	case CatalogType::COORDINATE_SYSTEM_ENTRY:
		return "Coordinate System";
	case CatalogType::TYPE_ENTRY:
		return "Type";
	case CatalogType::TABLE_ENTRY:
		return "Table";
	case CatalogType::SCHEMA_ENTRY:
		return "Schema";
	case CatalogType::DATABASE_ENTRY:
		return "Database";
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return "Table Function";
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return "Scalar Function";
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		return "Aggregate Function";
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		return "Window Function";
	case CatalogType::COPY_FUNCTION_ENTRY:
		return "Copy Function";
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
		return "Pragma Function";
	case CatalogType::MACRO_ENTRY:
		return "Macro Function";
	case CatalogType::TABLE_MACRO_ENTRY:
		return "Table Macro Function";
	case CatalogType::VIEW_ENTRY:
		return "View";
	case CatalogType::INDEX_ENTRY:
		return "Index";
	case CatalogType::PREPARED_STATEMENT:
		return "Prepared Statement";
	case CatalogType::SEQUENCE_ENTRY:
		return "Sequence";
	case CatalogType::TRIGGER_ENTRY:
		return "Trigger";
	case CatalogType::TOKENIZER_ENTRY:
		return "Tokenizer";
	case CatalogType::ROLE_ENTRY:
		return "Role";
	case CatalogType::FOREIGN_SERVER_ENTRY:
		return "Foreign Server";
	case CatalogType::SUBSCRIPTION_ENTRY:
		return "Subscription";
	case CatalogType::REPLICATION_ORIGIN_ENTRY:
		return "Replication Origin";
	case CatalogType::JOB_ENTRY:
		return "Job";
	case CatalogType::TABLESPACE_ENTRY:
		return "Tablespace";
	case CatalogType::FOREIGN_DATA_WRAPPER_ENTRY:
		return "Foreign Data Wrapper";
	case CatalogType::PROPERTY_GRAPH_ENTRY:
		return "Property Graph";
	case CatalogType::SECRET_ENTRY:
		return "Secret";
	case CatalogType::SECRET_TYPE_ENTRY:
		return "Secret Type";
	case CatalogType::SECRET_FUNCTION_ENTRY:
		return "Secret Function";
	case CatalogType::INVALID:
	case CatalogType::DELETED_ENTRY:
	case CatalogType::RENAMED_ENTRY:
	case CatalogType::DEPENDENCY_ENTRY:
		break;
	}
	return "INVALID";
}

std::string_view CatalogTypeToNoun(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
	case CatalogType::INDEX_ENTRY:
	case CatalogType::SEQUENCE_ENTRY:
		return "relation";
	case CatalogType::SCHEMA_ENTRY:
		return "schema";
	case CatalogType::DATABASE_ENTRY:
		return "database";
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
	case CatalogType::COPY_FUNCTION_ENTRY:
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return "function";
	case CatalogType::TYPE_ENTRY:
		return "type";
	case CatalogType::COLLATION_ENTRY:
		return "collation";
	case CatalogType::TOKENIZER_ENTRY:
		return "text search dictionary";
	case CatalogType::ROLE_ENTRY:
		return "role";
	case CatalogType::FOREIGN_SERVER_ENTRY:
		return "server";
	case CatalogType::FOREIGN_DATA_WRAPPER_ENTRY:
		return "foreign-data wrapper";
	case CatalogType::SUBSCRIPTION_ENTRY:
		return "subscription";
	case CatalogType::TRIGGER_ENTRY:
		return "trigger";
	case CatalogType::JOB_ENTRY:
		return "job";
	case CatalogType::TABLESPACE_ENTRY:
		return "tablespace";
	case CatalogType::COORDINATE_SYSTEM_ENTRY:
		return "coordinate system";
	case CatalogType::PROPERTY_GRAPH_ENTRY:
		return "property graph";
	default:
		return "object";
	}
}

// LCOV_EXCL_STOP

} // namespace duckdb
