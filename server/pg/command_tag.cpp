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

#include <iresearch/common/enums/set_type.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_object_info.hpp>
#include <iresearch/parser/parsed_data/alter_role_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_function_info.hpp>
#include <iresearch/parser/parsed_data/create_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/grant_info.hpp>
#include <iresearch/parser/parsed_data/object_name.hpp>
#include <iresearch/parser/statement/alter_statement.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/deallocate_statement.hpp>
#include <iresearch/parser/statement/discard_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/parser/statement/execute_statement.hpp>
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

ObjectTags TagsOf(duckdb::ObjectType type) {
  using enum duckdb::ObjectType;
  switch (type) {
    case Table:
      return {"CREATE TABLE", "DROP TABLE", "ALTER TABLE"};
    case View:
      return {"CREATE VIEW", "DROP VIEW", "ALTER VIEW"};
    case Sequence:
      return {"CREATE SEQUENCE", "DROP SEQUENCE", "ALTER SEQUENCE"};
    case Index:
      return {"CREATE INDEX", "DROP INDEX", "ALTER INDEX"};
    case Type:
      return {"CREATE TYPE", "DROP TYPE", "ALTER TYPE"};
    case Domain:
      return {"CREATE DOMAIN", "DROP DOMAIN", "ALTER DOMAIN"};
    case Function:
    case Macro:
    case TableMacro:
      return {"CREATE FUNCTION", "DROP FUNCTION", "ALTER FUNCTION"};
    case Procedure:
      return {"CREATE PROCEDURE", "DROP PROCEDURE", "ALTER PROCEDURE"};
    case Routine:
      return {{}, "DROP ROUTINE", "ALTER ROUTINE"};
    case Dictionary:
      return {"CREATE TEXT SEARCH DICTIONARY", "DROP TEXT SEARCH DICTIONARY",
              "ALTER TEXT SEARCH DICTIONARY"};
    case Job:
      return {"CREATE JOB", "DROP JOB", "ALTER JOB"};
    case Trigger:
      return {"CREATE TRIGGER", "DROP TRIGGER", "ALTER TRIGGER"};
    case Schema:
      return {"CREATE SCHEMA", "DROP SCHEMA", "ALTER SCHEMA"};
    case Database:
      return {"CREATE DATABASE", "DROP DATABASE", "ALTER DATABASE"};
    case Server:
      return {"CREATE SERVER", "DROP SERVER", "ALTER SERVER"};
    case Wrapper:
      return {{}, {}, "ALTER FOREIGN DATA WRAPPER"};
    case Tablespace:
      return {"CREATE TABLESPACE", "DROP TABLESPACE", "ALTER TABLESPACE"};
    case Role:
      return {"CREATE ROLE", "DROP ROLE", "ALTER ROLE"};
    case Secret:
      return {"CREATE SECRET", "DROP SECRET", {}};
    case Subscription:
      return {"CREATE SUBSCRIPTION", "DROP SUBSCRIPTION", "ALTER SUBSCRIPTION"};
  }
  SDB_UNREACHABLE();
}

duckdb::ObjectType TypeOf(const duckdb::CreateInfo& info) {
  using catalog::Kind;
  using duckdb::ObjectType;
  switch (info.kind) {
    case Kind::Table:
      return ObjectType::Table;
    case Kind::View:
      return ObjectType::View;
    case Kind::Sequence:
      return ObjectType::Sequence;
    case Kind::Index:
      return ObjectType::Index;
    case Kind::Type:
      return ObjectType::Type;
    case Kind::Function:
      return info.Cast<duckdb::CreateFunctionInfo>().type ==
                 catalog::FunctionDefinition::Type::Procedure
               ? ObjectType::Procedure
               : ObjectType::Function;
    case Kind::Dictionary:
      return ObjectType::Dictionary;
    case Kind::Job:
      return ObjectType::Job;
    case Kind::Trigger:
      return ObjectType::Trigger;
    case Kind::Schema:
      return ObjectType::Schema;
    case Kind::Database:
      return ObjectType::Database;
    case Kind::Server:
      return ObjectType::Server;
    case Kind::Tablespace:
      return ObjectType::Tablespace;
    case Kind::Role:
      return ObjectType::Role;
    case Kind::Secret:
      return ObjectType::Secret;
    case Kind::Subscription:
      return ObjectType::Subscription;
    default:
      SDB_UNREACHABLE();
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
  SDB_UNREACHABLE();
}

template<typename Info>
std::string_view TargetTag(const duckdb::AlterInfo& info) {
  return TagsOf(info.Cast<Info>().target.type).alter;
}

std::string_view AlterTag(const duckdb::AlterInfo& info) {
  using enum duckdb::AlterType;
  switch (info.type) {
    case Rename:
      return TargetTag<duckdb::RenameInfo>(info);
    case SetSchema:
      return TargetTag<duckdb::SetSchemaInfo>(info);
    case SetOwner:
      return TargetTag<duckdb::SetOwnerInfo>(info);
    case Table:
      return TargetTag<duckdb::AlterTableInfo>(info);
    case Function:
      return TargetTag<duckdb::AlterFunctionInfo>(info);
    case Index:
      return "ALTER INDEX";
    case Sequence:
      return "ALTER SEQUENCE";
    case Domain:
      return "ALTER DOMAIN";
    case Job:
      return "ALTER JOB";
    case Schema:
      return "ALTER SCHEMA";
    case Database:
      return "ALTER DATABASE";
    case Server:
      return "ALTER SERVER";
    case Subscription:
      return "ALTER SUBSCRIPTION";
    case Role:
      return "ALTER ROLE";
    case Comment:
      return "COMMENT";
    case Grant:
      return info.Cast<duckdb::GrantInfo>().grant.revoke ? "REVOKE" : "GRANT";
    case DefaultPrivileges:
      return "ALTER DEFAULT PRIVILEGES";
    case Membership: {
      const auto& membership = info.Cast<duckdb::MembershipInfo>();
      if (membership.group) {
        return "ALTER ROLE";
      }
      return membership.revoke ? "REVOKE ROLE" : "GRANT ROLE";
    }
    case Settings: {
      const auto& settings = info.Cast<duckdb::AlterSettingsInfo>();
      return settings.role.empty() && !settings.all_roles ? "ALTER DATABASE"
                                                          : "ALTER ROLE";
    }
    case Owned:
      return info.Cast<duckdb::AlterOwnedInfo>().new_owner ? "REASSIGN OWNED"
                                                           : "DROP OWNED";
  }
  SDB_UNREACHABLE();
}

const duckdb::SQLStatement* PreparedAs(const duckdb::ClientContext& context,
                                       std::string_view name) {
  const auto& statements = context.client_data->prepared_statements;
  const auto it = statements.find(name);
  return it != statements.end() && it->second
           ? it->second->plan->unbound_statement.get()
           : nullptr;
}

// `EXECUTE name` reports the underlying statement's tag in PG (e.g. a
// SELECT-backed prepared statement yields "SELECT N").
CommandTag ExecuteTag(const duckdb::ExecuteStatement& execute,
                      duckdb::ClientContext& context) {
  const auto* statement = PreparedAs(context, execute.name);
  return statement
           ? BuildCommandTag(*statement, context)
           : CommandTag{"EXECUTE", duckdb::StatementType::EXECUTE_STATEMENT};
}

}  // namespace

CommandTag BuildCommandTag(const duckdb::SQLStatement& statement,
                           duckdb::ClientContext& context) {
  auto make = [&](std::string_view s, bool rowcount = false) -> CommandTag {
    return {s, statement.type, rowcount};
  };
  using duckdb::StatementType;
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return make("SELECT", true);
    case StatementType::INSERT_STATEMENT:
      return make("INSERT", true);
    case StatementType::UPDATE_STATEMENT:
      return make("UPDATE", true);
    case StatementType::DELETE_STATEMENT:
      return make("DELETE", true);
    case StatementType::TRUNCATE_STATEMENT:
      return make("TRUNCATE TABLE");
    case StatementType::COPY_STATEMENT:
      return make("COPY", true);
    case StatementType::MERGE_INTO_STATEMENT:
      return make("MERGE", true);
    case StatementType::PREPARE_STATEMENT:
      return make("PREPARE");
    case StatementType::EXECUTE_STATEMENT:
      return ExecuteTag(statement.Cast<duckdb::ExecuteStatement>(), context);
    case StatementType::DEALLOCATE_STATEMENT:
      return make(statement.Cast<duckdb::DeallocateStatement>().name.empty()
                    ? "DEALLOCATE ALL"
                    : "DEALLOCATE");
    case StatementType::EXPLAIN_STATEMENT:
      return make("EXPLAIN");
    case StatementType::VACUUM_STATEMENT: {
      const auto& options =
        statement.Cast<duckdb::VacuumStatement>().info.options;
      return make(options.analyze && !options.vacuum ? "ANALYZE" : "VACUUM");
    }
    case StatementType::ANALYZE_STATEMENT:
      return make("ANALYZE");
    case StatementType::REINDEX_STATEMENT:
      return make("REINDEX");
    case StatementType::ATTACH_STATEMENT:
      return make("ATTACH");
    case StatementType::DETACH_STATEMENT:
      return make("DETACH");
    case StatementType::USE_STATEMENT:
      return make("USE");
    case StatementType::SET_STATEMENT:
      return make(statement.Cast<duckdb::SetStatement>().set_type ==
                      duckdb::SetType::RESET
                    ? "RESET"
                    : "SET");
    case StatementType::VARIABLE_SET_STATEMENT:
      return make("SET");
    case StatementType::CALL_STATEMENT:
      return make("CALL");
    case StatementType::CHECKPOINT_STATEMENT:
      return make("CHECKPOINT");
    case StatementType::DISCARD_STATEMENT:
      return make(
        DiscardTag(statement.Cast<duckdb::DiscardStatement>().target));
    case StatementType::EXECUTE_JOB_STATEMENT:
      return make("EXECUTE JOB");
    case StatementType::PRAGMA_STATEMENT:
      return make("PRAGMA");
    case StatementType::EXPORT_STATEMENT:
      return make("EXPORT DATABASE");
    case StatementType::IMPORT_STATEMENT:
      return make("IMPORT DATABASE");
    case StatementType::CREATE_STATEMENT: {
      const auto& info = *statement.Cast<duckdb::CreateStatement>().info;
      // CREATE TABLE AS / SELECT INTO complete as "SELECT n" in PG, not
      // "CREATE TABLE n" (createas.c uses CMDTAG_SELECT). The CHANGED_ROWS
      // count they return is the rows produced, matching PG's es_processed.
      if (info.kind == catalog::Kind::Table &&
          info.Cast<duckdb::CreateTableInfo>().query) {
        return make("SELECT", true);
      }
      return make(TagsOf(TypeOf(info)).create);
    }
    case StatementType::DROP_STATEMENT:
      return make(
        TagsOf(statement.Cast<duckdb::DropStatement>().info.type).drop);
    case StatementType::ALTER_STATEMENT:
      return make(AlterTag(*statement.Cast<duckdb::AlterStatement>().info));
    case StatementType::TRANSACTION_STATEMENT:
      switch (statement.Cast<duckdb::TransactionStatement>().info.type) {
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
  return context ? PreparedAs(*context, prepared.GetName()) : nullptr;
}

CommandTag ExpandedCommandTag(
  const CommandTag& written,
  std::span<const std::unique_ptr<duckdb::SQLStatement>> expansion,
  duckdb::ClientContext& context) {
  return expansion.size() == 1 &&
             expansion.front()->type == duckdb::StatementType::SELECT_STATEMENT
           ? BuildCommandTag(*expansion.front(), context)
           : written;
}

}  // namespace sdb::pg
