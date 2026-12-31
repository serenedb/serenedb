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

#include "server/network/pg/command_tag.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/alter_object.hpp"
#include "server/parser/info/alter_role.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/create.hpp"
#include "server/parser/info/create_function.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/info/create_type.hpp"
#include "server/parser/info/grant.hpp"
#include "server/parser/info/object_name.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/cursor.hpp"
#include "server/parser/statement/deallocate.hpp"
#include "server/parser/statement/discard.hpp"
#include "server/parser/statement/drop.hpp"
#include "server/parser/statement/execute.hpp"
#include "server/parser/statement/set.hpp"
#include "server/parser/statement/set_type.hpp"
#include "server/parser/statement/transaction.hpp"
#include "server/parser/statement/vacuum.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"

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
      return irs::utils::downCast<duckdb::CreateTypeInfo>(info).domain
               ? ObjectType::Domain
               : ObjectType::Type;
    case Kind::Function:
      return irs::utils::downCast<duckdb::CreateFunctionInfo>(info).type ==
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
    case duckdb::DiscardTarget::LISTENERS:
      return "UNLISTEN";
  }
  SDB_UNREACHABLE();
}

template<typename Info>
std::string_view TargetTag(const duckdb::AlterInfo& info) {
  return TagsOf(irs::utils::downCast<Info>(info).target.type).alter;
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
      return irs::utils::downCast<duckdb::GrantInfo>(info).grant.revoke
               ? "REVOKE"
               : "GRANT";
    case DefaultPrivileges:
      return "ALTER DEFAULT PRIVILEGES";
    case Membership: {
      const auto& membership =
        irs::utils::downCast<duckdb::MembershipInfo>(info);
      if (membership.group) {
        return "ALTER ROLE";
      }
      return membership.revoke ? "REVOKE ROLE" : "GRANT ROLE";
    }
    case Settings: {
      const auto& settings =
        irs::utils::downCast<duckdb::AlterSettingsInfo>(info);
      return settings.role.empty() && !settings.all_roles ? "ALTER DATABASE"
                                                          : "ALTER ROLE";
    }
    case Owned:
      return irs::utils::downCast<duckdb::AlterOwnedInfo>(info).new_owner
               ? "REASSIGN OWNED"
               : "DROP OWNED";
  }
  SDB_UNREACHABLE();
}

// `EXECUTE name` reports the underlying statement's tag in PG (e.g. a
// SELECT-backed prepared statement yields "SELECT N").
CommandTag ExecuteTag(const duckdb::ExecuteStatement& execute,
                      duckdb::ClientContext& context) {
  const auto& statements = ConnectionContext::Get(context).prepared_statements;
  const auto it = statements.find(execute.name);
  return it != statements.end() && it->second
           ? BuildCommandTag(*it->second->plan->unbound_statement, context)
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
      return ExecuteTag(
        irs::utils::downCast<duckdb::ExecuteStatement>(statement), context);
    case StatementType::DEALLOCATE_STATEMENT:
      return make(irs::utils::downCast<duckdb::DeallocateStatement>(statement)
                      .name.empty()
                    ? "DEALLOCATE ALL"
                    : "DEALLOCATE");
    case StatementType::EXPLAIN_STATEMENT:
      return make("EXPLAIN");
    case StatementType::VACUUM_STATEMENT: {
      const auto& options =
        irs::utils::downCast<duckdb::VacuumStatement>(statement).info.options;
      return make(options.analyze && !options.vacuum ? "ANALYZE" : "VACUUM");
    }
    case StatementType::ANALYZE_STATEMENT:
      return make("ANALYZE");
    case StatementType::REINDEX_STATEMENT:
      return make("REINDEX");
    case StatementType::LOCK_STATEMENT:
      return make("LOCK TABLE");
    case StatementType::SET_CONSTRAINTS_STATEMENT:
      return make("SET CONSTRAINTS");
    case StatementType::DECLARE_CURSOR_STATEMENT:
      return make("DECLARE CURSOR");
    case StatementType::FETCH_STATEMENT:
      return make(irs::utils::downCast<duckdb::FetchStatement>(statement).moves
                    ? "MOVE"
                    : "FETCH",
                  true);
    case StatementType::CLOSE_CURSOR_STATEMENT:
      return make(irs::utils::downCast<duckdb::CloseCursorStatement>(statement)
                      .cursor.empty()
                    ? "CLOSE CURSOR ALL"
                    : "CLOSE CURSOR");
    case StatementType::ATTACH_STATEMENT:
      return make("ATTACH");
    case StatementType::DETACH_STATEMENT:
      return make("DETACH");
    case StatementType::USE_STATEMENT:
      return make("USE");
    case StatementType::SET_STATEMENT:
      return make(
        irs::utils::downCast<duckdb::SetStatement>(statement).set_type ==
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
      return make(DiscardTag(
        irs::utils::downCast<duckdb::DiscardStatement>(statement).target));
    case StatementType::EXECUTE_JOB_STATEMENT:
      return make("EXECUTE JOB");
    case StatementType::PRAGMA_STATEMENT:
      return make("PRAGMA");
    case StatementType::EXPORT_STATEMENT:
      return make("EXPORT DATABASE");
    case StatementType::IMPORT_STATEMENT:
      return make("IMPORT DATABASE");
    case StatementType::CREATE_STATEMENT: {
      const auto& info =
        *irs::utils::downCast<duckdb::CreateStatement>(statement).info;
      const bool from_query =
        info.kind == catalog::Kind::Table &&
        irs::utils::downCast<duckdb::CreateTableInfo>(info).query;
      return make(from_query ? "CREATE TABLE AS" : TagsOf(TypeOf(info)).create);
    }
    case StatementType::DROP_STATEMENT:
      return make(
        TagsOf(irs::utils::downCast<duckdb::DropStatement>(statement).info.type)
          .drop);
    case StatementType::ALTER_STATEMENT:
      return make(AlterTag(
        *irs::utils::downCast<duckdb::AlterStatement>(statement).info));
    case StatementType::TRANSACTION_STATEMENT:
      switch (irs::utils::downCast<duckdb::TransactionStatement>(statement)
                .info.type) {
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

}  // namespace sdb::pg
