////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "pg/command_tag.h"

#include <iresearch/common/enums/catalog_type.hpp>
#include <iresearch/common/enums/set_type.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_scalar_function_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_info.hpp>
#include <iresearch/parser/parsed_data/create_macro_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/parsed_data/extra_drop_info.hpp>
#include <iresearch/parser/statement/alter_statement.hpp>
#include <iresearch/parser/statement/call_statement.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/delete_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/parser/statement/execute_statement.hpp>
#include <iresearch/parser/statement/multi_statement.hpp>
#include <iresearch/parser/statement/pragma_statement.hpp>
#include <iresearch/parser/statement/set_statement.hpp>
#include <iresearch/parser/statement/transaction_statement.hpp>
#include <iresearch/parser/statement/vacuum_statement.hpp>
#include <iresearch/utils/system_compiler.hpp>

namespace sdb::pg {
namespace {

struct ObjectTags {
  std::string_view create;
  std::string_view drop;
  std::string_view alter;
};

ObjectTags TagsOf(duckdb::CatalogType type, bool procedure) {
  using enum duckdb::CatalogType;
  switch (type) {
    case TABLE_ENTRY:
      return {"CREATE TABLE", "DROP TABLE", "ALTER TABLE"};
    case VIEW_ENTRY:
      return {"CREATE VIEW", "DROP VIEW", "ALTER VIEW"};
    case INDEX_ENTRY:
      return {"CREATE INDEX", "DROP INDEX", "ALTER INDEX"};
    case SCHEMA_ENTRY:
      return {"CREATE SCHEMA", "DROP SCHEMA", "ALTER SCHEMA"};
    case SEQUENCE_ENTRY:
      return {"CREATE SEQUENCE", "DROP SEQUENCE", "ALTER SEQUENCE"};
    case TYPE_ENTRY:
      return {"CREATE TYPE", "DROP TYPE", "ALTER TYPE"};
    case MACRO_ENTRY:
    case TABLE_MACRO_ENTRY:
      if (procedure) {
        return {"CREATE PROCEDURE", "DROP PROCEDURE", "ALTER PROCEDURE"};
      }
      return {"CREATE FUNCTION", "DROP FUNCTION", "ALTER FUNCTION"};
    case DATABASE_ENTRY:
      return {"CREATE DATABASE", "DROP DATABASE", "ALTER DATABASE"};
    case TABLESPACE_ENTRY:
      return {"CREATE TABLESPACE", "DROP TABLESPACE", "ALTER TABLESPACE"};
    case TRIGGER_ENTRY:
      return {"CREATE TRIGGER", "DROP TRIGGER", "ALTER TRIGGER"};
    case ROLE_ENTRY:
      return {"CREATE ROLE", "DROP ROLE", "ALTER ROLE"};
    case FOREIGN_SERVER_ENTRY:
      return {"CREATE SERVER", "DROP SERVER", "ALTER SERVER"};
    case TOKENIZER_ENTRY:
      return {"CREATE TEXT SEARCH DICTIONARY", "DROP TEXT SEARCH DICTIONARY",
              "ALTER TEXT SEARCH DICTIONARY"};
    case JOB_ENTRY:
      return {"CREATE JOB", "DROP JOB", "ALTER JOB"};
    case SUBSCRIPTION_ENTRY:
      return {"CREATE SUBSCRIPTION", "DROP SUBSCRIPTION", "ALTER SUBSCRIPTION"};
    case PROPERTY_GRAPH_ENTRY:
      return {"CREATE PROPERTY GRAPH", "DROP PROPERTY GRAPH",
              "ALTER PROPERTY GRAPH"};
    default:
      return {"CREATE", "DROP", "ALTER"};
  }
}

std::string_view DiscardTag(duckdb::DiscardTarget target) {
  switch (target) {
    case duckdb::DiscardTarget::ALL:
      return "DISCARD ALL";
    case duckdb::DiscardTarget::PLANS:
      return "DISCARD PLANS";
    case duckdb::DiscardTarget::SEQUENCES:
      return "DISCARD SEQUENCES";
    case duckdb::DiscardTarget::TEMP:
      return "DISCARD TEMP";
  }
  return "DISCARD";
}

std::string_view AlterRoutineTag(bool include_functions,
                                 bool include_procedures) {
  if (!include_procedures) {
    return "ALTER FUNCTION";
  }
  return include_functions ? "ALTER ROUTINE" : "ALTER PROCEDURE";
}

std::string_view AlterTag(const duckdb::AlterInfo& info) {
  using enum duckdb::AlterType;
  switch (info.type) {
    case ALTER_TABLE:
      return "ALTER TABLE";
    case ALTER_VIEW:
      return "ALTER VIEW";
    case ALTER_SEQUENCE:
    case CHANGE_OWNERSHIP:
      return "ALTER SEQUENCE";
    case ALTER_SCALAR_FUNCTION: {
      const auto& function = info.Cast<duckdb::AlterScalarFunctionInfo>();
      return AlterRoutineTag(function.include_functions,
                             function.include_procedures);
    }
    case ALTER_TABLE_FUNCTION:
      return "ALTER FUNCTION";
    case SET_COMMENT:
    case SET_COLUMN_COMMENT:
      return "COMMENT";
    case ALTER_DATABASE:
      return "ALTER DATABASE";
    case ALTER_TABLESPACE:
      return "ALTER TABLESPACE";
    case ALTER_DATABASE_SETTINGS: {
      const auto& settings = info.Cast<duckdb::AlterDatabaseSettingsInfo>();
      return settings.role.empty() && !settings.all_roles ? "ALTER DATABASE"
                                                          : "ALTER ROLE";
    }
    case ALTER_SCHEMA:
      return "ALTER SCHEMA";
    case ALTER_INDEX:
      return "ALTER INDEX";
    case ALTER_JOB:
      return "ALTER JOB";
    case SET_SCHEMA:
      return TagsOf(info.GetCatalogType(), false).alter;
    case ALTER_SUBSCRIPTION:
      return "ALTER SUBSCRIPTION";
    case ALTER_PROPERTY_GRAPH:
      return "ALTER PROPERTY GRAPH";
    case ALTER_OWNED:
      return info.Cast<duckdb::AlterOwnedInfo>().new_owner.empty()
               ? "DROP OWNED"
               : "REASSIGN OWNED";
    case ALTER_ROLE: {
      const auto& role = info.Cast<duckdb::AlterRoleInfo>();
      if ((role.grant_role.empty() && role.granted_roles.empty()) ||
          role.alter_group) {
        return "ALTER ROLE";
      }
      return role.revoke ? "REVOKE ROLE" : "GRANT ROLE";
    }
    case ALTER_PERMISSIONS: {
      const auto& permissions = info.Cast<duckdb::AlterPermissionsInfo>();
      if (permissions.default_objtype != duckdb::CatalogType::INVALID) {
        return "ALTER DEFAULT PRIVILEGES";
      }
      if (!permissions.new_owner.empty()) {
        if (permissions.entry_catalog_type ==
              duckdb::CatalogType::MACRO_ENTRY ||
            permissions.entry_catalog_type ==
              duckdb::CatalogType::TABLE_MACRO_ENTRY) {
          return AlterRoutineTag(permissions.include_functions,
                                 permissions.include_procedures);
        }
        return TagsOf(permissions.entry_catalog_type, false).alter;
      }
      return permissions.revoke ? "REVOKE" : "GRANT";
    }
    case INVALID:
    case REPLACE_DEFINITION:
      return "ALTER";
  }
  SDB_UNREACHABLE();
}

// `EXECUTE name` reports the underlying statement's tag in PG (e.g. a
// SELECT-backed prepared statement yields "SELECT N"). Look the referenced
// statement up in DuckDB's client-local prepared-statement catalog.
CommandTag ExecuteTag(const duckdb::ExecuteStatement& execute,
                      duckdb::ClientContext& context) {
  auto& client_data = duckdb::ClientData::Get(context);
  auto it = client_data.prepared_statements.find(execute.name);
  if (it == client_data.prepared_statements.end() || !it->second) {
    return {"EXECUTE", duckdb::StatementType::EXECUTE_STATEMENT};
  }
  using duckdb::StatementType;
  const auto inner = it->second->plan->statement_type;
  switch (inner) {
    case StatementType::SELECT_STATEMENT:
      return {"SELECT", inner, true};
    case StatementType::INSERT_STATEMENT:
      return {"INSERT", inner, true};
    case StatementType::UPDATE_STATEMENT:
      return {"UPDATE", inner, true};
    case StatementType::DELETE_STATEMENT:
      return {"DELETE", inner, true};
    default:
      return {duckdb::StatementTypeToString(inner), inner};
  }
}

}  // namespace

CommandTag BuildCommandTag(const duckdb::SQLStatement& statement,
                           duckdb::ClientContext& context) {
  auto make = [&](std::string_view s, bool rowcount = false) -> CommandTag {
    return {s, statement.type, rowcount};
  };
  using duckdb::StatementType;
  switch (statement.type) {
    case StatementType::MULTI_STATEMENT: {
      const auto& multi = statement.Cast<duckdb::MultiStatement>();
      return BuildCommandTag(*multi.statements[multi.written_statement],
                             context);
    }
    case StatementType::SELECT_STATEMENT:
      return make("SELECT", true);
    case StatementType::INSERT_STATEMENT:
      return make("INSERT", true);
    case StatementType::UPDATE_STATEMENT:
      return make("UPDATE", true);
    case StatementType::DELETE_STATEMENT:
      if (statement.Cast<duckdb::DeleteStatement>().node->is_truncate) {
        return make("TRUNCATE TABLE");
      }
      return make("DELETE", true);
    case StatementType::COPY_STATEMENT:
      return make("COPY", true);
    case StatementType::MERGE_INTO_STATEMENT:
      return make("MERGE", true);
    case StatementType::PREPARE_STATEMENT:
      return make("PREPARE");
    case StatementType::EXECUTE_STATEMENT:
      return ExecuteTag(statement.Cast<duckdb::ExecuteStatement>(), context);
    case StatementType::EXPLAIN_STATEMENT:
      return make("EXPLAIN");
    case StatementType::VACUUM_STATEMENT: {
      const auto& options =
        statement.Cast<duckdb::VacuumStatement>().info->options;
      return make(options.analyze && !options.vacuum ? "ANALYZE" : "VACUUM");
    }
    case StatementType::ANALYZE_STATEMENT:
      return make("ANALYZE");
    case StatementType::ATTACH_STATEMENT:
      return make("ATTACH");
    case StatementType::DETACH_STATEMENT:
      return make("DETACH");
    case StatementType::SET_STATEMENT:
      return make(statement.Cast<duckdb::SetStatement>().set_type ==
                      duckdb::SetType::RESET
                    ? "RESET"
                    : "SET");
    case StatementType::VARIABLE_SET_STATEMENT:
      return make("SET");
    case StatementType::CALL_STATEMENT: {
      const auto& function = statement.Cast<duckdb::CallStatement>()
                               .function->Cast<duckdb::FunctionExpression>();
      const auto& name = function.FunctionName();
      return make(function.IsBuiltin() &&
                      (name == "checkpoint" || name == "force_checkpoint")
                    ? "CHECKPOINT"
                    : "CALL");
    }
    case StatementType::PRAGMA_STATEMENT:
      if (statement.Cast<duckdb::PragmaStatement>().info->name ==
          "import_database") {
        return make("IMPORT DATABASE");
      }
      return make("PRAGMA");
    case StatementType::EXPORT_STATEMENT:
      return make("EXPORT DATABASE");
    case StatementType::CREATE_STATEMENT:
    case StatementType::CREATE_FUNC_STATEMENT: {
      const auto& info = *statement.Cast<duckdb::CreateStatement>().info;
      // CREATE TABLE AS / SELECT INTO complete as "SELECT n" in PG, not
      // "CREATE TABLE n" (createas.c uses CMDTAG_SELECT). DuckDB models
      // CTAS as a duckdb::CreateTableInfo carrying a non-null query; the
      // CHANGED_ROWS count it returns is the rows produced, matching PG's
      // es_processed.
      if (info.type == duckdb::CatalogType::TABLE_ENTRY &&
          info.Cast<duckdb::CreateTableInfo>().query) {
        return make("SELECT", true);
      }
      const bool procedure =
        (info.type == duckdb::CatalogType::MACRO_ENTRY ||
         info.type == duckdb::CatalogType::TABLE_MACRO_ENTRY) &&
        info.Cast<duckdb::CreateMacroInfo>().is_procedure;
      return make(TagsOf(info.type, procedure).create);
    }
    case StatementType::DROP_STATEMENT: {
      const auto& info = *statement.Cast<duckdb::DropStatement>().info;
      if (info.type == duckdb::CatalogType::PREPARED_STATEMENT) {
        if (info.extra_drop_info) {
          return make(DiscardTag(
            info.extra_drop_info->Cast<duckdb::ExtraDropDiscardInfo>().target));
        }
        return make(info.GetQualifiedName().Name().empty() ? "DEALLOCATE ALL"
                                                           : "DEALLOCATE");
      }
      return make(TagsOf(info.type, info.is_procedure).drop);
    }
    case StatementType::ALTER_STATEMENT:
      return make(AlterTag(*statement.Cast<duckdb::AlterStatement>().info));
    case StatementType::TRANSACTION_STATEMENT:
      switch (statement.Cast<duckdb::TransactionStatement>().info->type) {
        case duckdb::TransactionType::BEGIN_TRANSACTION:
          return make("BEGIN");
        case duckdb::TransactionType::COMMIT:
          return make("COMMIT");
        case duckdb::TransactionType::ROLLBACK:
          return make("ROLLBACK");
        case duckdb::TransactionType::INVALID:
          SDB_UNREACHABLE();
      }
      SDB_UNREACHABLE();
    default:
      return make(duckdb::StatementTypeToString(statement.type));
  }
}

const duckdb::SQLStatement* UnboundStatement(
  const duckdb::PreparedStatement& prepared) {
  const auto context = prepared.TryGetContext();
  if (!context) {
    return nullptr;
  }
  const auto& statements =
    duckdb::ClientData::Get(*context).prepared_statements;
  const auto it = statements.find(prepared.GetName());
  return it != statements.end() && it->second
           ? it->second->plan->unbound_statement.get()
           : nullptr;
}

CommandTag ExpandedCommandTag(
  const CommandTag& written,
  std::span<const duckdb::unique_ptr<duckdb::SQLStatement>> expansion,
  duckdb::ClientContext& context) {
  return expansion.size() == 1 &&
             expansion.front()->type == duckdb::StatementType::SELECT_STATEMENT
           ? BuildCommandTag(*expansion.front(), context)
           : written;
}

}  // namespace sdb::pg
