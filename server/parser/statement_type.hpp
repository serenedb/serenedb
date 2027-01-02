////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/secret/secrets_of.hpp"
#include "server/session/result/eagerness.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Statement Types
//===--------------------------------------------------------------------===//
enum class StatementType : uint8_t {
  INVALID_STATEMENT,       // invalid statement type
  SELECT_STATEMENT,        // select statement type
  INSERT_STATEMENT,        // insert statement type
  UPDATE_STATEMENT,        // update statement type
  CREATE_STATEMENT,        // create statement type
  DELETE_STATEMENT,        // delete statement type
  PREPARE_STATEMENT,       // prepare statement type
  EXECUTE_STATEMENT,       // execute statement type
  ALTER_STATEMENT,         // alter statement type
  TRANSACTION_STATEMENT,   // transaction statement type,
  COPY_STATEMENT,          // copy type
  ANALYZE_STATEMENT,       // analyze type
  VARIABLE_SET_STATEMENT,  // variable set statement type
  CREATE_FUNC_STATEMENT,   // create func statement type
  EXPLAIN_STATEMENT,       // explain statement type
  DROP_STATEMENT,          // DROP statement type
  EXPORT_STATEMENT,        // EXPORT statement type
  PRAGMA_STATEMENT,        // PRAGMA statement type
  VACUUM_STATEMENT,        // VACUUM statement type
  CALL_STATEMENT,          // CALL statement type
  SET_STATEMENT,           // SET statement type
  LOGICAL_PLAN_STATEMENT,
  ATTACH_STATEMENT,
  DETACH_STATEMENT,
  COPY_DATABASE_STATEMENT,
  MERGE_INTO_STATEMENT,
  REINDEX_STATEMENT,
  IMPORT_STATEMENT,
  DISCARD_STATEMENT,
  CHECKPOINT_STATEMENT,
  EXECUTE_JOB_STATEMENT,
  USE_STATEMENT,
  TRUNCATE_STATEMENT,
  DEALLOCATE_STATEMENT,
  LOCK_STATEMENT,
  SET_CONSTRAINTS_STATEMENT,
  DECLARE_CURSOR_STATEMENT,
  FETCH_STATEMENT,
  CLOSE_CURSOR_STATEMENT,
  ENUM_SIZE,  // This has to stay the last entry of the type!
};

std::string_view StatementTypeToString(StatementType type);

enum class StatementReturnType : uint8_t {
  QUERY_RESULT,  // the statement returns a query result (e.g. for display to
                 // the user)
  CHANGED_ROWS,  // the statement returns a single row containing the number of
                 // changed rows (e.g. an insert stmt)
  NOTHING,       // the statement returns nothing
};

struct FileGrant {
  std::string path;
  RoleCapability capability = RoleCapability::None;
  sdb::catalog::SecretsOf secrets = sdb::catalog::SecretsOf::Session;
};

//! A struct containing various properties of a SQL statement
struct StatementProperties {
  std::optional<sdb::catalog::Oid> writes;
  //! FORCED for a statement whose side effects cannot wait for a consumer: it
  //! runs to completion before the call that returns its result does, and its
  //! result is never streamed
  ResultEagerness result_eagerness = ResultEagerness::FORCED;
  //! Whether or not all parameters have successfully had their types determined
  bool bound_all_parameters = true;
  //! What type of data the statement returns
  StatementReturnType return_type = StatementReturnType::QUERY_RESULT;
  //! Whether or not the statement ALWAYS requires a rebind
  bool always_require_rebind = false;
  bool executes_prepared_statement = false;
  bool runs_stored_text = false;
  bool parallel_unsafe = false;
  idx_t parameter_count = 0;
  std::vector<FileGrant> file_grants;
  std::vector<sdb::catalog::Oid> file_roles;
  std::vector<std::string> storage_locations;

  void Writes(sdb::catalog::Oid server);
  void AddFiles(const StatementProperties& scan);
};

}  // namespace duckdb
