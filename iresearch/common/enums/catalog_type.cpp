#include "iresearch/common/enums/catalog_type.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

// LCOV_EXCL_START
string CatalogTypeToString(CatalogType type) {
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

string CatalogTypeToNoun(CatalogType type) {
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
	default:
		return "object";
	}
}

CatalogType CatalogTypeFromString(const string &type) {
	if (type == "Collation") {
		return CatalogType::COLLATION_ENTRY;
	}
	if (type == "Coordinate System") {
		return CatalogType::COORDINATE_SYSTEM_ENTRY;
	}
	if (type == "Type") {
		return CatalogType::TYPE_ENTRY;
	}
	if (type == "Table") {
		return CatalogType::TABLE_ENTRY;
	}
	if (type == "Schema") {
		return CatalogType::SCHEMA_ENTRY;
	}
	if (type == "Database") {
		return CatalogType::DATABASE_ENTRY;
	}
	if (type == "Table Function") {
		return CatalogType::TABLE_FUNCTION_ENTRY;
	}
	if (type == "Scalar Function") {
		return CatalogType::SCALAR_FUNCTION_ENTRY;
	}
	if (type == "Aggregate Function") {
		return CatalogType::AGGREGATE_FUNCTION_ENTRY;
	}
	if (type == "Copy Function") {
		return CatalogType::COPY_FUNCTION_ENTRY;
	}
	if (type == "Pragma Function") {
		return CatalogType::PRAGMA_FUNCTION_ENTRY;
	}
	if (type == "Macro Function") {
		return CatalogType::MACRO_ENTRY;
	}
	if (type == "Table Macro Function") {
		return CatalogType::TABLE_MACRO_ENTRY;
	}
	if (type == "View") {
		return CatalogType::VIEW_ENTRY;
	}
	if (type == "Index") {
		return CatalogType::INDEX_ENTRY;
	}
	if (type == "Prepared Statement") {
		return CatalogType::PREPARED_STATEMENT;
	}
	if (type == "Sequence") {
		return CatalogType::SEQUENCE_ENTRY;
	}
	if (type == "Trigger") {
		return CatalogType::TRIGGER_ENTRY;
	}
	if (type == "Tokenizer") {
		return CatalogType::TOKENIZER_ENTRY;
	}
	if (type == "Role") {
		return CatalogType::ROLE_ENTRY;
	}
	if (type == "Foreign Server") {
		return CatalogType::FOREIGN_SERVER_ENTRY;
	}
	if (type == "Subscription") {
		return CatalogType::SUBSCRIPTION_ENTRY;
	}
	if (type == "Replication Origin") {
		return CatalogType::REPLICATION_ORIGIN_ENTRY;
	}
	if (type == "Job") {
		return CatalogType::JOB_ENTRY;
	}
	if (type == "Tablespace") {
		return CatalogType::TABLESPACE_ENTRY;
	}
	if (type == "Foreign Data Wrapper") {
		return CatalogType::FOREIGN_DATA_WRAPPER_ENTRY;
	}
	if (type == "INVALID") {
		return CatalogType::INVALID;
	}
	throw InternalException("Unrecognized CatalogType '%s'", type);
}

// LCOV_EXCL_STOP

} // namespace duckdb
