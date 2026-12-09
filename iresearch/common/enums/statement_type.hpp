//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/statement_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/result_eagerness.hpp"
#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/table_index.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/unordered_set.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/enums/database_modification_type.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/optional.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Statement Types
//===--------------------------------------------------------------------===//
enum class StatementType : uint8_t {
	INVALID_STATEMENT,      // invalid statement type
	SELECT_STATEMENT,       // select statement type
	INSERT_STATEMENT,       // insert statement type
	UPDATE_STATEMENT,       // update statement type
	CREATE_STATEMENT,       // create statement type
	DELETE_STATEMENT,       // delete statement type
	PREPARE_STATEMENT,      // prepare statement type
	EXECUTE_STATEMENT,      // execute statement type
	ALTER_STATEMENT,        // alter statement type
	TRANSACTION_STATEMENT,  // transaction statement type,
	COPY_STATEMENT,         // copy type
	ANALYZE_STATEMENT,      // analyze type
	VARIABLE_SET_STATEMENT, // variable set statement type
	CREATE_FUNC_STATEMENT,  // create func statement type
	EXPLAIN_STATEMENT,      // explain statement type
	DROP_STATEMENT,         // DROP statement type
	EXPORT_STATEMENT,       // EXPORT statement type
	PRAGMA_STATEMENT,       // PRAGMA statement type
	VACUUM_STATEMENT,       // VACUUM statement type
	CALL_STATEMENT,         // CALL statement type
	SET_STATEMENT,          // SET statement type
	LOAD_STATEMENT,         // LOAD statement type
	RELATION_STATEMENT,
	EXTENSION_STATEMENT,
	LOGICAL_PLAN_STATEMENT,
	ATTACH_STATEMENT,
	DETACH_STATEMENT,
	MULTI_STATEMENT,
	COPY_DATABASE_STATEMENT,
	UPDATE_EXTENSIONS_STATEMENT,
	MERGE_INTO_STATEMENT,
	CONNECT_STATEMENT,
	DISCONNECT_STATEMENT,
	EXTERNAL_RESOURCE_STATEMENT,
	PASSTHROUGH_STATEMENT,
	ENUM_SIZE // This has to stay the last entry of the type!
};

DUCKDB_API std::string_view StatementTypeToString(StatementType type);

enum class StatementReturnType : uint8_t {
	QUERY_RESULT, // the statement returns a query result (e.g. for display to the user)
	CHANGED_ROWS, // the statement returns a single row containing the number of changed rows (e.g. an insert stmt)
	NOTHING       // the statement returns nothing
};

std::string_view StatementReturnTypeToString(StatementReturnType type);

class Catalog;
class CatalogEntry;
class ClientContext;

struct FileGrant {
	string path;
	RoleCapability capability = RoleCapability::None;
};

//! A struct containing various properties of a SQL statement
struct StatementProperties {
	StatementProperties()
	    : requires_valid_transaction(true), result_eagerness(ResultEagerness::FORCED), bound_all_parameters(true),
	      return_type(StatementReturnType::QUERY_RESULT), parameter_count(0), always_require_rebind(false) {
	}

	struct CatalogIdentity {
		idx_t catalog_oid;
		optional_idx catalog_version;

		bool operator==(const CatalogIdentity &rhs) const {
			return catalog_oid == rhs.catalog_oid && catalog_version == rhs.catalog_version;
		}

		bool operator!=(const CatalogIdentity &rhs) const {
			return !operator==(rhs);
		}
	};

	struct ModificationInfo {
		CatalogIdentity identity;
		DatabaseModificationType modifications;
	};

	struct DataRead {
		const CatalogEntry *entry = nullptr;
		idx_t version = 0;
		TableIndex table_index;
		idx_t layout_version = 0;
	};

	//! The set of databases this statement will read from
	identifier_map_t<CatalogIdentity> read_databases;
	//! The set of databases this statement will modify
	identifier_map_t<ModificationInfo> modified_databases;
	vector<DataRead> data_reads;
	bool point_reads_only = false;
	bool layout_dependent = false;
	//! Whether or not the statement requires a valid transaction. Almost all statements require this, with the
	//! exception of ROLLBACK
	bool requires_valid_transaction;
	//! FORCED for a statement whose side effects cannot wait for a consumer: it runs to completion
	//! before the call that returns its result does, and its result is never streamed
	ResultEagerness result_eagerness;
	//! Whether or not all parameters have successfully had their types determined
	bool bound_all_parameters;
	//! What type of data the statement returns
	StatementReturnType return_type;
	//! The number of prepared statement parameters
	idx_t parameter_count;
	//! Whether or not the statement ALWAYS requires a rebind
	bool always_require_rebind;
	bool executes_prepared_statement = false;
	bool parallel_unsafe = false;
	idx_t binding_generation = 0;
	vector<FileGrant> file_grants;
	vector<string> storage_locations;
	bool hide_secrets = false;

	bool IsReadOnly() {
		return modified_databases.empty();
	}

	void RegisterDBRead(Catalog &catalog, ClientContext &context);
	void RegisterDBModify(Catalog &catalog, ClientContext &context, DatabaseModificationType modification);
	void RegisterDataRead(const CatalogEntry &entry, ClientContext &context, TableIndex table_index = TableIndex());
};

} // namespace duckdb
