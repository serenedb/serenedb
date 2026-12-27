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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "catalog/names.hpp"
#include "catalog/progress.hpp"
#include "catalog/rights.hpp"
#include "catalog/scope.hpp"
#include "catalog/statement/alter.hpp"
#include "catalog/statement/table.hpp"
#include "catalog/transaction.hpp"
#include "connector/table_columns.hpp"
#include "iresearch/common/postgres_bool.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/pg/client.hpp"
#include "iresearch/pg/conninfo.hpp"
#include "iresearch/pg/types/pg_lsn.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "pg/connection_context.hpp"
#include "pg/sql_utils.hpp"
#include "replication/publication.hpp"
#include "replication/publisher_session.hpp"
#include "replication/subscription_engine.hpp"
#include "search/store.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::ProgressValue;
using sdb::catalog::PublishedTable;
using sdb::catalog::RoleAccess;
using sdb::catalog::RunScope;
using sdb::catalog::SubscriptionDefinition;
using sdb::catalog::TableDefinition;
using sdb::catalog::TableProgress;
using sdb::replication::Publication;
using sdb::replication::PublicationList;
using sdb::replication::PublicationQuery;
using sdb::replication::PublishedColumn;
using sdb::replication::PublishedDefinition;
using sdb::replication::PublisherResult;
using sdb::replication::ReadPublication;
using sdb::replication::SortTables;

namespace {

constexpr std::string_view kAlterSubscription = "ALTER_SUBSCRIPTION";

struct SubscriptionOptions {
  std::optional<bool> connect;
  std::optional<bool> enabled;
  std::optional<bool> create_slot;
  std::optional<bool> copy_data;
  std::optional<bool> refresh;
  std::optional<bool> binary;
  std::optional<bool> disable_on_error;
  std::optional<bool> password_required;
  std::optional<bool> run_as_owner;
  std::optional<bool> failover;
  std::optional<bool> create_tables;
  std::optional<std::string> slot_name;
  std::optional<SubscriptionDefinition::SynchronousCommit> synchronous_commit;
  std::optional<SubscriptionDefinition::Origin> origin;
  std::optional<SubscriptionDefinition::Streaming> streaming;
  std::optional<uint64_t> lsn;
};

enum class Allowed : uint32_t {
  Connect = 1 << 0,
  Enabled = 1 << 1,
  CreateSlot = 1 << 2,
  SlotName = 1 << 3,
  CopyData = 1 << 4,
  SynchronousCommit = 1 << 5,
  Refresh = 1 << 6,
  Binary = 1 << 7,
  Streaming = 1 << 8,
  TwoPhase = 1 << 9,
  DisableOnError = 1 << 10,
  PasswordRequired = 1 << 11,
  RunAsOwner = 1 << 12,
  Origin = 1 << 13,
  Failover = 1 << 14,
  Lsn = 1 << 15,
  CreateTables = 1 << 16,
};

constexpr Allowed operator|(Allowed a, Allowed b) noexcept {
  return static_cast<Allowed>(std::to_underlying(a) | std::to_underlying(b));
}

constexpr bool Has(Allowed set, Allowed option) noexcept {
  return (std::to_underlying(set) & std::to_underlying(option)) != 0;
}

constexpr auto kSetOptions =
  Allowed::SlotName | Allowed::SynchronousCommit | Allowed::Binary |
  Allowed::Streaming | Allowed::DisableOnError | Allowed::PasswordRequired |
  Allowed::RunAsOwner | Allowed::Origin | Allowed::Failover;

constexpr auto kCreateOptions =
  kSetOptions | Allowed::Connect | Allowed::Enabled | Allowed::CreateSlot |
  Allowed::CopyData | Allowed::TwoPhase | Allowed::CreateTables;

constexpr auto kPublicationOptions = Allowed::Refresh | Allowed::CopyData;

struct BooleanOption {
  std::string_view name;
  Allowed option;
  std::optional<bool> SubscriptionOptions::* value;
};

constexpr auto kBooleanOptions = std::to_array<BooleanOption>({
  {"connect", Allowed::Connect, &SubscriptionOptions::connect},
  {"enabled", Allowed::Enabled, &SubscriptionOptions::enabled},
  {"create_slot", Allowed::CreateSlot, &SubscriptionOptions::create_slot},
  {"copy_data", Allowed::CopyData, &SubscriptionOptions::copy_data},
  {"refresh", Allowed::Refresh, &SubscriptionOptions::refresh},
  {"binary", Allowed::Binary, &SubscriptionOptions::binary},
  {"disable_on_error", Allowed::DisableOnError,
   &SubscriptionOptions::disable_on_error},
  {"password_required", Allowed::PasswordRequired,
   &SubscriptionOptions::password_required},
  {"run_as_owner", Allowed::RunAsOwner, &SubscriptionOptions::run_as_owner},
  {"failover", Allowed::Failover, &SubscriptionOptions::failover},
  {"create_tables", Allowed::CreateTables, &SubscriptionOptions::create_tables},
});

bool ParseBool(std::string_view option, const Value& value,
               std::string_view otherwise = {}) {
  bool on = false;
  if (!ParsePostgresBool(value.ToString(), on)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(option, " requires a Boolean value", otherwise));
  }
  return on;
}

SubscriptionDefinition::SynchronousCommit ParseSynchronousCommit(
  const Value& value) {
  const auto text = value.ToString();
  const auto level =
    magic_enum::enum_cast<SubscriptionDefinition::SynchronousCommit>(
      text, magic_enum::case_insensitive);
  if (!level) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"synchronous_commit\": \"", text,
              "\""));
  }
  return *level;
}

SubscriptionDefinition::Origin ParseOrigin(const Value& value) {
  const auto text = value.ToString();
  const auto origin = magic_enum::enum_cast<SubscriptionDefinition::Origin>(
    text, magic_enum::case_insensitive);
  if (!origin) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized origin value: \"", text, "\""));
  }
  return *origin;
}

SubscriptionDefinition::Streaming ParseStreaming(const Value& value) {
  using enum SubscriptionDefinition::Streaming;
  if (absl::EqualsIgnoreCase(value.ToString(), "parallel")) {
    return Parallel;
  }
  return ParseBool("streaming", value, " or \"parallel\"") ? On : Off;
}

uint64_t ParseSkip(const Value& value) {
  const auto text = value.ToString();
  if (absl::EqualsIgnoreCase(text, "none")) {
    return 0;
  }
  const auto lsn = irs::pg::ParseLsn(text);
  if (!lsn) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("invalid input syntax for type pg_lsn: \"", text, "\""));
  }
  return *lsn;
}

SubscriptionOptions ParseOptions(const sdb::catalog::Options& options,
                                 Allowed allowed) {
  SubscriptionOptions result;
  for (const auto& [name, value] : options) {
    const auto is = [&](std::string_view option, Allowed bit) {
      return name == option && Has(allowed, bit);
    };
    const auto boolean =
      absl::c_find_if(kBooleanOptions, [&](const BooleanOption& option) {
        return is(option.name, option.option);
      });
    if (boolean != kBooleanOptions.end()) {
      result.*(boolean->value) = ParseBool(name, value);
    } else if (is("slot_name", Allowed::SlotName)) {
      auto slot = value.ToString();
      result.slot_name =
        absl::EqualsIgnoreCase(slot, "none") ? std::string{} : std::move(slot);
    } else if (is("synchronous_commit", Allowed::SynchronousCommit)) {
      result.synchronous_commit = ParseSynchronousCommit(value);
    } else if (is("origin", Allowed::Origin)) {
      result.origin = ParseOrigin(value);
    } else if (is("streaming", Allowed::Streaming)) {
      result.streaming = ParseStreaming(value);
    } else if (is("lsn", Allowed::Lsn)) {
      result.lsn = ParseSkip(value);
    } else if (!is("two_phase", Allowed::TwoPhase)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("unrecognized subscription parameter: \"", name, "\""));
    } else if (ParseBool(name, value)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("two_phase = true is not supported"));
    }
  }
  return result;
}

void RequireExclusive(bool conflict, std::string_view a, std::string_view b) {
  if (conflict) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(a, " and ", b, " are mutually exclusive options"));
  }
}

void SetOptions(SubscriptionDefinition& definition,
                const SubscriptionOptions& options) {
  definition.slot = options.slot_name.value_or(std::move(definition.slot));
  definition.synchronous_commit =
    options.synchronous_commit.value_or(definition.synchronous_commit);
  definition.origin = options.origin.value_or(definition.origin);
  definition.streaming = options.streaming.value_or(definition.streaming);
  definition.binary = options.binary.value_or(definition.binary);
  definition.disable_on_error =
    options.disable_on_error.value_or(definition.disable_on_error);
  definition.password_required =
    options.password_required.value_or(definition.password_required);
  definition.run_as_owner =
    options.run_as_owner.value_or(definition.run_as_owner);
  definition.failover = options.failover.value_or(definition.failover);
  definition.create_tables =
    options.create_tables.value_or(definition.create_tables);
  RequireExclusive(definition.binary && definition.create_tables,
                   "binary = true", "create_tables = true");
}

void CheckServerFiles(const RoleAccess& role, std::string_view connection) {
  if (irs::pg::NamesServerFiles(connection) &&
      !Check(role, RoleCapability::ReadServerFiles)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied to use server files in the connection string"),
      ERR_DETAIL("Only roles with privileges of the \"pg_read_server_files\" "
                 "role may use the passfile, service and SSL file options."));
  }
}

void CheckConnection(std::string_view connection, bool must_use_password) {
  const auto options = [&] {
    try {
      return irs::pg::ConnInfoValues(connection);
    } catch (const irs::SqlException& ex) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("invalid connection string syntax: ", ex.message()));
    }
  }();
  if (must_use_password &&
      absl::c_none_of(options, [](const irs::pg::ConnInfoValue& option) {
        return option.name == "password" && !option.value.empty();
      })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED),
                    ERR_MSG("password is required"),
                    ERR_DETAIL("Non-superuser subscriptions must set a "
                               "password in the connection string."));
  }
}

void RequireDistinct(const std::vector<std::string>& publications) {
  irs::containers::FlatHashSet<std::string_view> seen;
  seen.reserve(publications.size());
  for (const auto& publication : publications) {
    if (!seen.insert(publication).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG("publication name \"", publication, "\" used more than once"));
    }
  }
}

PublisherResult Call(ClientContext& context, const Object& subscription,
                     absl::FunctionRef<bool(irs::pg::Connection&)> body) {
  sdb::replication::Publisher publisher;
  try {
    publisher =
      sdb::replication::PublisherOf(context.View().Stored(), subscription);
  } catch (const irs::SqlException& ex) {
    return {.error = ex.error()};
  }
  return sdb::replication::CallPublisher(publisher.connection,
                                         subscription.header.name,
                                         publisher.require_password, body);
}

void RequireConnected(const Object& subscription,
                      const PublisherResult& result) {
  if (!result.connected) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CONNECTION_FAILURE),
      ERR_MSG("subscription \"", subscription.header.name,
              "\" could not connect to the publisher: ", result.error.errmsg));
  }
}

std::string OtherOriginsQuery(const SubscriptionDefinition& definition) {
  auto query = absl::StrCat(
    "SELECT DISTINCT P.pubname AS pubname\n"
    "FROM pg_publication P,\n"
    "     LATERAL pg_get_publication_tables(P.pubname) GPT\n"
    "     JOIN pg_subscription_rel PS ON (GPT.relid = PS.srrelid OR"
    "     GPT.relid IN (SELECT relid FROM pg_partition_ancestors(PS.srrelid) "
    "UNION"
    "                   SELECT relid FROM pg_partition_tree(PS.srrelid))),\n"
    "     pg_class C JOIN pg_namespace N ON (N.oid = C.relnamespace)\n"
    "WHERE C.oid = GPT.relid AND P.pubname IN (",
    PublicationList(definition.publications), ")\n");
  for (const auto& table : definition.tables) {
    absl::StrAppend(
      &query, "AND NOT (N.nspname = ", sdb::pg::QuoteLiteral(table.schema),
      " AND C.relname = ", sdb::pg::QuoteLiteral(table.name), ")\n");
  }
  return query;
}

std::string TablesQuery(int server_version, std::string_view publications) {
  if (server_version >= 16) {
    return absl::StrCat(
      "SELECT DISTINCT n.nspname, c.relname, gpt.attrs\n"
      "  FROM pg_class c\n"
      "  JOIN pg_namespace n ON n.oid = c.relnamespace\n"
      "  JOIN (SELECT (pg_get_publication_tables(VARIADIC "
      "array_agg(pubname::text))).*\n"
      "          FROM pg_publication WHERE pubname IN (",
      publications, ")) AS gpt ON gpt.relid = c.oid");
  }
  return absl::StrCat("SELECT DISTINCT t.schemaname, t.tablename",
                      server_version >= 15 ? ", t.attnames" : "",
                      "\n  FROM pg_catalog.pg_publication_tables t\n"
                      " WHERE t.pubname IN (",
                      publications, ")");
}

std::vector<std::string_view> FirstColumn(const irs::pg::Result& result) {
  std::vector<std::string_view> values;
  if (result.Columns() == 0) {
    return values;
  }
  values.reserve(result.Rows());
  for (size_t row = 0; row != result.Rows(); ++row) {
    if (!result.IsNull(row, 0)) {
      values.push_back(result.Value(row, 0));
    }
  }
  return values;
}

std::string Quoted(const std::vector<std::string_view>& names) {
  return absl::StrJoin(names, ", ",
                       [](std::string* out, std::string_view name) {
                         absl::StrAppend(out, "\"", name, "\"");
                       });
}

void WarnMissing(ClientContext& context,
                 const SubscriptionDefinition& definition,
                 const irs::pg::Result& publications) {
  const auto there = FirstColumn(publications);
  std::vector<std::string_view> missing;
  for (const auto& publication : definition.publications) {
    if (!absl::c_linear_search(there, publication)) {
      missing.push_back(publication);
    }
  }
  if (!missing.empty()) {
    const bool one = missing.size() == 1;
    context.WarnUser(
      absl::StrCat(one ? "publication " : "publications ", Quoted(missing),
                   one ? " does not exist on the publisher"
                       : " do not exist on the publisher"),
      ERRCODE_UNDEFINED_OBJECT);
  }
}

void WarnOtherOrigins(ClientContext& context, const Object& subscription,
                      const irs::pg::Result& other_origins) {
  const auto publications = FirstColumn(other_origins);
  if (publications.empty()) {
    return;
  }
  const bool one = publications.size() == 1;
  context.AddNotice(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
    ERR_MSG("subscription \"", subscription.header.name,
            "\" requested copy_data with origin = NONE but might copy data "
            "that had a different origin"),
    ERR_DETAIL("The subscription being created subscribes to ",
               one ? "a publication (" : "publications (", Quoted(publications),
               one ? ") that contains" : ") that contain",
               " tables that are written to by other subscriptions."),
    ERR_HINT("Verify that initial data copied from the publisher tables did "
             "not come from other origins.")));
}

Publication NamesOnly(const irs::pg::Result& rows) {
  Publication publication;
  if (rows.Columns() < 2) {
    return publication;
  }
  publication.tables.reserve(rows.Rows());
  for (size_t row = 0; row != rows.Rows(); ++row) {
    if (!rows.IsNull(row, 0) && !rows.IsNull(row, 1)) {
      publication.tables.push_back({.table = {
                                      std::string{rows.Value(row, 0)},
                                      std::string{rows.Value(row, 1)},
                                    }});
    }
  }
  SortTables(publication.tables);
  return publication;
}

Publication FetchPublication(ClientContext& context, const Object& subscription,
                             bool copy_data) {
  const auto& definition = subscription.As<SubscriptionDefinition>();
  const auto list = PublicationList(definition.publications);
  irs::pg::Result publications;
  irs::pg::Result other_origins;
  std::vector<irs::pg::Result> tables;
  bool listed = false;
  const auto result =
    Call(context, subscription, [&](irs::pg::Connection& publisher) {
      if (!publisher.Execute(absl::StrCat("SELECT t.pubname FROM\n"
                                          " pg_catalog.pg_publication t WHERE\n"
                                          " t.pubname IN (",
                                          list, ")"),
                             &publications)) {
        return false;
      }
      listed = true;
      return (!copy_data ||
              definition.origin != SubscriptionDefinition::Origin::None ||
              publisher.Execute(OtherOriginsQuery(definition),
                                &other_origins)) &&
             publisher.Execute(definition.create_tables
                                 ? PublicationQuery(definition.publications,
                                                    publisher.ServerVersion())
                                 : TablesQuery(publisher.ServerVersion(), list),
                               tables);
    });
  RequireConnected(subscription, result);
  if (!result.ok) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_FAILURE),
                    ERR_MSG("could not receive list of ",
                            listed ? "replicated tables" : "publications",
                            " from the publisher: ", result.error.errmsg));
  }
  WarnMissing(context, definition, publications);
  WarnOtherOrigins(context, subscription, other_origins);
  return definition.create_tables ? ReadPublication(tables)
                                  : NamesOnly(tables.front());
}

void CreateSlot(ClientContext& context, const Object& subscription) {
  const auto& definition = subscription.As<SubscriptionDefinition>();
  const auto result =
    Call(context, subscription, [&](irs::pg::Connection& publisher) {
      return publisher.Execute(
        absl::StrCat("CREATE_REPLICATION_SLOT ",
                     sdb::pg::QuoteIdentifier(definition.slot),
                     " LOGICAL pgoutput",
                     publisher.ServerVersion() < 15 ? " NOEXPORT_SNAPSHOT"
                     : definition.failover ? " (SNAPSHOT 'nothing', FAILOVER)"
                                           : " (SNAPSHOT 'nothing')"),
        nullptr);
    });
  RequireConnected(subscription, result);
  if (!result.ok) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("could not create replication slot \"",
                            definition.slot, "\": ", result.error.errmsg));
  }
  context.AddNotice(
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                   ERR_MSG("created replication slot \"", definition.slot,
                           "\" on publisher")));
}

void DropSlot(ClientContext& context, const Object& subscription) {
  const auto& slot = subscription.As<SubscriptionDefinition>().slot;
  const auto result =
    Call(context, subscription, [&](irs::pg::Connection& publisher) {
      return publisher.Execute(
        absl::StrCat("DROP_REPLICATION_SLOT ", sdb::pg::QuoteIdentifier(slot),
                     " WAIT"),
        nullptr);
    });
  if (!result.connected) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CONNECTION_FAILURE),
      ERR_MSG("could not connect to publisher when attempting to drop "
              "replication slot \"",
              slot, "\": ", result.error.errmsg),
      ERR_HINT("Use ALTER SUBSCRIPTION ... DISABLE to disable the "
               "subscription, and then use ALTER SUBSCRIPTION ... SET "
               "(slot_name = NONE) to disassociate it from the slot."));
  }
  if (!result.ok) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_FAILURE),
                    ERR_MSG("could not drop replication slot \"", slot,
                            "\" on publisher: ", result.error.errmsg));
  }
  context.AddNotice(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
    ERR_MSG("dropped replication slot \"", slot, "\" on publisher")));
}

void AlterSlotFailover(ClientContext& context, const Object& subscription) {
  const auto& definition = subscription.As<SubscriptionDefinition>();
  const auto result =
    Call(context, subscription, [&](irs::pg::Connection& publisher) {
      return publisher.Execute(
        absl::StrCat("ALTER_REPLICATION_SLOT ",
                     sdb::pg::QuoteIdentifier(definition.slot), " ( FAILOVER ",
                     definition.failover ? "true" : "false", " )"),
        nullptr);
    });
  RequireConnected(subscription, result);
  if (!result.ok) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("could not alter replication slot \"",
                            definition.slot, "\": ", result.error.errmsg));
  }
}

struct NewSubscription {
  Object object;
  bool must_use_password = true;
  bool connect = true;
  bool enabled = true;
  bool create_slot = true;
  bool copy_data = true;
};

void CheckCreateOptions(SubscriptionOptions& options) {
  const bool enabled = options.enabled.value_or(false);
  const bool create_slot = options.create_slot.value_or(false);
  if (!options.connect.value_or(true)) {
    RequireExclusive(enabled, "connect = false", "enabled = true");
    RequireExclusive(create_slot, "connect = false", "create_slot = true");
    RequireExclusive(options.copy_data.value_or(false), "connect = false",
                     "copy_data = true");
    options.enabled = false;
    options.create_slot = false;
    options.copy_data = false;
  }
  if (!options.slot_name || !options.slot_name->empty()) {
    return;
  }
  RequireExclusive(enabled, "slot_name = NONE", "enabled = true");
  RequireExclusive(create_slot, "slot_name = NONE", "create_slot = true");
  const auto require_false = [](const std::optional<bool>& option,
                                std::string_view name) {
    if (option.value_or(true)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("subscription with slot_name = NONE must also "
                              "set ",
                              name, " = false"));
    }
  };
  require_false(options.enabled, "enabled");
  require_false(options.create_slot, "create_slot");
}

class LocalTables final {
 public:
  LocalTables(ClientContext& context, const Object& subscription)
    : _context{context},
      _place{subscription.header.parent},
      _owner{
        .names = {.place = _place},
        .role = subscription.header.owner,
        .role_database = _place,
      } {}

  const Object* Find(const PublishedTable& table) const {
    const auto schema = FindSchema(table.schema);
    const auto& version = _context.View().VersionOf(_place);
    const auto oid =
      schema == 0
        ? Oid{0}
        : version.Find(NameView{schema, NameSet::Relations, table.name});
    return oid == 0 ? nullptr : version.Find(oid).get();
  }

  Oid Create(const PublishedDefinition& published) const {
    const auto& table = published.table;
    if (FindSchema(table.schema) == 0) {
      auto schema = std::make_unique<CreateSchemaInfo>();
      schema->name = QualifiedName{Database(), {}, Identifier{table.schema}};
      Run(CreateStatement{std::move(schema)});
    }
    auto info = std::make_unique<CreateTableInfo>();
    info->name = NameOf(table);
    info->columns.reserve(published.columns.size());
    for (const auto& column : published.columns) {
      info->columns.push_back(ColumnOf(column));
    }
    if (!published.key.empty()) {
      info->constraints.push_back(KeyOf(published));
    }
    Run(CreateStatement{std::move(info)});
    return Find(table)->header.oid;
  }

  Oid TakeOver(const Object& table, const PublishedDefinition& published,
               bool copy_data) const {
    const auto& [schema, name] = published.table;
    if (table.header.kind != Kind::Table) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("cannot use relation \"", schema, ".", name,
                "\" as logical replication target"),
        ERR_DETAIL(sdb::catalog::NotSupportedFor(table.header.kind)));
    }
    if (const auto info = Adjustment(table, published, true);
        !info->actions.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                      ERR_MSG("relation \"", schema, ".", name,
                              "\" already exists with a different definition"),
                      ERR_HINT("Drop the table, or run ", info->ToString()));
    }
    if (copy_data && table.running &&
        table.RunningAs<sdb::search::Store>().LiveDocs() != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("relation \"", schema, ".", name, "\" already has rows"),
        ERR_HINT("Drop or truncate the table to copy the published rows, or "
                 "use copy_data = false to keep its rows."));
    }
    return table.header.oid;
  }

  void Adjust(const Object& table, const PublishedDefinition& published,
              bool keep_rows) const {
    auto info = Adjustment(table, published, keep_rows);
    if (!info->actions.empty()) {
      Run(AlterStatement{std::move(info)});
    }
  }

 private:
  std::unique_ptr<AlterTableInfo> Adjustment(
    const Object& table, const PublishedDefinition& published,
    bool keep_rows) const {
    const auto& definition = table.As<TableDefinition>();
    auto info = std::make_unique<AlterTableInfo>();
    info->target.object = ObjectName{NameOf(published.table)};
    auto& actions = info->actions;
    const auto* key = sdb::connector::PrimaryKeyOf(definition);
    if (!SameKey(definition, key, published)) {
      if (key) {
        actions.emplace_back(
          AlterTableInfo::DropConstraint{.name = Identifier{key->name}});
      }
      if (!published.key.empty()) {
        actions.emplace_back(
          AlterTableInfo::AddConstraint{.constraint = KeyOf(published)});
      }
    }
    for (const auto& column : published.columns) {
      const auto* own = sdb::catalog::ColumnNamed(definition, column.name);
      if (!own) {
        actions.emplace_back(
          AlterTableInfo::AddColumn{.column = ColumnOf(column)});
      } else if (!own->type.EqualsIncludingCollation(column.type)) {
        actions.emplace_back(AlterTableInfo::SetColumnType{
          .column = {Identifier{column.name}},
          .type = column.type,
          .expression = keep_rows ? nullptr : ConstantExpression::Null(),
        });
      }
    }
    return info;
  }

  static ParsedColumn ColumnOf(const PublishedColumn& column) {
    return {.name = Identifier{column.name}, .type = column.type};
  }

  static ParsedConstraint KeyOf(const PublishedDefinition& published) {
    ParsedConstraint key;
    key.type = Constraint::Type::Primary;
    if (published.key_deferrable) {
      key.check_mode = ConstraintCheckMode::DEFERRED;
    }
    key.columns.reserve(published.key.size());
    for (const auto& column : published.key) {
      key.columns.emplace_back(column);
    }
    return key;
  }

  static bool SameKey(const TableDefinition& table, const Constraint* key,
                      const PublishedDefinition& published) {
    if (!key) {
      return published.key.empty();
    }
    return key->IsDeferred() == published.key_deferrable &&
           absl::c_equal(
             key->columns, published.key, [&](Oid oid, std::string_view name) {
               const auto* column = sdb::catalog::ColumnNamed(table, name);
               return column && column->oid == oid;
             });
  }

  Oid FindSchema(std::string_view name) const {
    return _context.View().VersionOf(_place).Find(
      NameView{_place, NameSet::Schemas, name});
  }

  Identifier Database() const {
    return Identifier{_context.View().Get(_place).header.name};
  }

  QualifiedName NameOf(const PublishedTable& table) const {
    return {Database(), Identifier{table.schema}, Identifier{table.name}};
  }

  void Run(SQLStatement&& statement) const {
    RunStatement(_context, &_owner, std::move(statement));
  }

  ClientContext& _context;
  const Oid _place;
  const RunScope _owner;
};

std::vector<TableProgress> ChangedTables(ClientContext& context,
                                         const Object& subscription,
                                         const ProgressValue& progress,
                                         const Publication& publication,
                                         bool copy_data) {
  const auto& definition = subscription.As<SubscriptionDefinition>();
  const LocalTables local{context, subscription};
  const auto is_own = [](const TableProgress* known, const Object* table) {
    return known && table && known->created == table->header.oid;
  };
  const char state = copy_data ? 'i' : 'r';
  std::vector<TableProgress> changed;
  for (const auto& published : publication.tables) {
    const auto& name = published.table;
    const bool subscribed = absl::c_binary_search(definition.tables, name);
    const auto* table = local.Find(name);
    const auto* known = progress.Find(name);
    if (!definition.create_tables) {
      if (!table) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                        ERR_MSG("relation \"", name.schema, ".", name.name,
                                "\" does not exist"));
      }
      if (!subscribed) {
        changed.push_back({.table = name, .state = state});
      }
    } else if (!is_own(known, table)) {
      changed.push_back({
        .table = name,
        .state = state,
        .created = table ? local.TakeOver(*table, published, copy_data)
                         : local.Create(published),
        .source = published.source,
      });
    } else if (!subscribed || known->source != published.source) {
      const bool same_rows =
        subscribed && HoldsSameRows(known->source, published.source);
      if (!subscribed && !copy_data) {
        local.Adjust(*table, published, true);
      }
      changed.push_back({
        .table = name,
        .position = same_rows ? known->position : 0,
        .state = same_rows    ? known->state
                 : subscribed ? 'i'
                              : state,
        .created = known->created,
        .source = published.source,
        .indexes = known->indexes,
      });
    }
  }
  if (progress.tables) {
    for (const auto& known : *progress.tables) {
      if (!publication.Find(known.table) &&
          !is_own(&known, local.Find(known.table))) {
        changed.push_back({.table = known.table, .gone = true});
      }
    }
  }
  return changed;
}

std::vector<PublishedTable> NamesOf(const Publication& publication) {
  std::vector<PublishedTable> names;
  names.reserve(publication.tables.size());
  for (const auto& table : publication.tables) {
    names.push_back(table.table);
  }
  return names;
}

void Subscribe(ClientContext& context, const NewSubscription& created) {
  if (created.create_slot) {
    sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
      "CREATE SUBSCRIPTION ... WITH (create_slot = true)");
  }
  auto subscription = created.object;
  const auto oid = subscription.header.oid;
  std::vector<TableProgress> tables;
  CheckNewNames(context.View(), subscription);
  CheckConnection(subscription.As<SubscriptionDefinition>().connection,
                  created.must_use_password);
  if (created.connect) {
    const auto publication =
      FetchPublication(context, subscription, created.copy_data);
    tables =
      ChangedTables(context, subscription, {}, publication, created.copy_data);
    auto definition = std::make_shared<SubscriptionDefinition>(
      subscription.As<SubscriptionDefinition>());
    definition->tables = NamesOf(publication);
    subscription.definition = std::move(definition);
  }
  Change change{context};
  change.PutNamed(std::move(subscription));
  std::move(change).Apply();
  const auto& made = context.View().Get(oid);
  context.Transaction().Advance(
    made, {
            .enabled = sdb::catalog::ProgressSwap{.value = created.enabled},
            .tables = std::move(tables),
          });
  if (!created.connect) {
    context.AddNotice(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_WARNING),
      ERR_MSG("subscription was created, but is not connected"),
      ERR_HINT("To initiate replication, you must manually create the "
               "replication slot, enable the subscription, and refresh the "
               "subscription.")));
  } else if (created.create_slot) {
    CreateSlot(context, made);
  }
}

bool Follow(ClientContext& context, const Object& subscription,
            const Publication& publication, bool copy_data) {
  auto changed = ChangedTables(context, subscription,
                               context.Transaction().ProgressOf(subscription),
                               publication, copy_data);
  if (changed.empty()) {
    return false;
  }
  context.Transaction().Advance(subscription, {.tables = std::move(changed)});
  return true;
}

void Refresh(ClientContext& context, const Object& subscription,
             SubscriptionDefinition& definition, bool copy_data) {
  const auto publication = FetchPublication(context, subscription, copy_data);
  Follow(context, subscription, publication, copy_data);
  definition.tables = NamesOf(publication);
}

void ChangePublications(SubscriptionDefinition& definition,
                        const AlterSubscriptionInfo& alter,
                        std::string_view name) {
  using Action = AlterSubscriptionInfo::Action;
  auto& current = definition.publications;
  if (alter.action == Action::SetPublication) {
    current = alter.publications;
    return;
  }
  const bool add = alter.action == Action::AddPublication;
  for (const auto& publication : alter.publications) {
    const auto it = absl::c_find(current, publication);
    if ((it != current.end()) == add) {
      THROW_SQL_ERROR(
        ERR_CODE(add ? ERRCODE_DUPLICATE_OBJECT : ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("publication \"", publication,
                add ? "\" is already in subscription \""
                    : "\" is not in subscription \"",
                name, "\""));
    }
    if (add) {
      current.push_back(publication);
    } else {
      current.erase(it);
    }
  }
  if (current.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("cannot drop all the publications from a subscription"));
  }
}

void Skip(ClientContext& context, const Object& subscription, uint64_t lsn) {
  const auto position = context.Transaction().ProgressOf(subscription).position;
  if (lsn != 0 && lsn <= position) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("skip WAL location (LSN ", irs::pg::FormatLsn(lsn),
                            ") must be greater than origin LSN ",
                            irs::pg::FormatLsn(position)));
  }
  context.Transaction().Advance(
    subscription, {.skip = sdb::catalog::ProgressSwap{.value = lsn}});
}

void Enable(ClientContext& context, const Object& subscription, bool enable) {
  if (enable && subscription.As<SubscriptionDefinition>().slot.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("cannot enable subscription that does not have a slot name"));
  }
  context.Transaction().Advance(
    subscription, {.enabled = sdb::catalog::ProgressSwap{.value = enable}});
}

void ChangeOptions(ClientContext& context, Object& subscription,
                   SubscriptionDefinition& definition,
                   const SubscriptionOptions& options, bool enabled) {
  if (enabled && options.slot_name && options.slot_name->empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("cannot set slot_name = NONE for enabled subscription"));
  }
  if (options.failover) {
    if (enabled || definition.slot.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("cannot set option \"failover\" for ",
                enabled ? "enabled subscription"
                        : "a subscription that does not have a slot name"));
    }
    sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
      "ALTER SUBSCRIPTION ... SET (failover)");
  }
  const bool failover = definition.failover;
  SetOptions(definition, options);
  if (definition.failover != failover) {
    AlterSlotFailover(context, subscription);
  }
}

void AlterSubscription(ClientContext& context, Oid oid,
                       const AlterSubscriptionInfo& alter,
                       const SubscriptionOptions& options) {
  using enum AlterSubscriptionInfo::Action;
  const auto& found = context.View().Find(oid);
  if (!found) {
    sdb::catalog::ThrowConcurrentUpdate();
  }
  const auto& before = *found;
  auto& connection = sdb::ConnectionContext::Get(context);
  const bool enabled = context.Transaction().ProgressOf(before).enabled;
  auto definition = std::make_shared<SubscriptionDefinition>(
    before.As<SubscriptionDefinition>());
  Object after{before.header, definition, before.running};
  switch (alter.action) {
    case Enable:
    case Disable:
      duckdb::Enable(context, before, alter.action == Enable);
      return;
    case Skip:
      duckdb::Skip(context, before, *options.lsn);
      return;
    case SetConnection:
      definition->connection = alter.connection;
      break;
    case SetPublication:
    case AddPublication:
    case DropPublication:
      ChangePublications(*definition, alter, before.header.name);
      if (!options.refresh.value_or(true)) {
        break;
      }
      if (!enabled) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("ALTER SUBSCRIPTION with refresh is not allowed for disabled "
                  "subscriptions"),
          ERR_HINT("Use ALTER SUBSCRIPTION ... SET PUBLICATION ... WITH "
                   "(refresh = false)."));
      }
      connection.PreventInTransactionBlock("ALTER SUBSCRIPTION with refresh");
      Refresh(context, after, *definition, options.copy_data.value_or(true));
      break;
    case RefreshPublication:
      if (!enabled) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("ALTER SUBSCRIPTION ... REFRESH is not allowed "
                                "for disabled subscriptions"));
      }
      connection.PreventInTransactionBlock("ALTER SUBSCRIPTION ... REFRESH");
      Refresh(context, after, *definition, options.copy_data.value_or(true));
      break;
    case SetOptions:
      ChangeOptions(context, after, *definition, options, enabled);
      break;
  }
  Change change{context};
  change.Put(before, std::move(definition));
  std::move(change).Apply();
}

}  // namespace

bool FollowPublication(ClientContext& context, Oid subscription,
                       const Publication& publication) {
  const auto& found = context.View().Find(subscription);
  if (!found) {
    sdb::catalog::ThrowConcurrentUpdate();
  }
  const auto before = *found;
  bool changed = Follow(context, before, publication, true);
  auto names = NamesOf(publication);
  if (names != before.As<SubscriptionDefinition>().tables) {
    auto definition = std::make_shared<SubscriptionDefinition>(
      before.As<SubscriptionDefinition>());
    definition->tables = std::move(names);
    Change change{context};
    change.Put(before, std::move(definition));
    std::move(change).Apply();
    changed = true;
  }
  return changed;
}

bool HoldsSameRows(std::span<const std::string> known,
                   std::span<const std::string> published) {
  return absl::c_all_of(published, [&](std::string_view part) {
    return absl::c_any_of(known, [&](std::string_view was) {
      return part == was || part.starts_with(absl::StrCat(was, ","));
    });
  });
}

void AdjustTable(ClientContext& context, Oid subscription,
                 const PublishedDefinition& published) {
  const auto& found = context.View().Find(subscription);
  if (!found) {
    sdb::catalog::ThrowConcurrentUpdate();
  }
  const LocalTables local{context, *found};
  local.Adjust(*local.Find(published.table), published, false);
}

void CheckSubscription(Binder& binder, const Object& subscription) {
  RequirePassword(binder.CheckAs(),
                  subscription.As<SubscriptionDefinition>().password_required);
}

BoundStatement BindCreateSubscription(Binder& binder,
                                      CreateSubscriptionInfo& info) {
  constexpr std::string_view kStatement = "CREATE SUBSCRIPTION";
  RequireInstance(binder, kStatement,
                  "Use ATTACH to read tables of a PostgreSQL server.");
  const auto& role = binder.CheckAs();
  Check(role, sdb::catalog::StatementRule::CreateSubscription).Require();
  const auto& database = CurrentDatabase(binder, kStatement);
  const auto place = database.header.oid;
  if (sdb::catalog::IsSession(place)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("a temporary database has no subscriptions"));
  }
  Check(binder.View(), role, database, AclMode::Create).Require();
  RequireDistinct(info.publications);
  auto options = ParseOptions(info.options, kCreateOptions);
  const bool password_required = options.password_required.value_or(true);
  CheckCreateOptions(options);
  RequirePassword(role, password_required);
  CheckServerFiles(role, info.connection);
  auto definition = std::make_shared<SubscriptionDefinition>();
  definition->connection = info.connection;
  definition->publications = info.publications;
  definition->slot = std::string{info.name.name};
  SetOptions(*definition, options);
  const Change change{binder.context, binder.GetRunScope().get()};
  const auto oid = change.NewOid(false);
  NewSubscription created{
    .object =
      {
        .header = NewHeader(change, Kind::Subscription, oid, place,
                            std::string{info.name.name}),
        .definition = std::move(definition),
      },
    .must_use_password = password_required && !role.superuser,
    .connect = options.connect.value_or(true),
    .enabled = options.enabled.value_or(true),
    .create_slot = options.create_slot.value_or(true),
    .copy_data = options.copy_data.value_or(true),
  };
  Writes(binder, oid);
  return BindRun(binder, "CREATE_SUBSCRIPTION",
                 [created = std::move(created)](ClientContext& context) {
                   Subscribe(context, created);
                 });
}

BoundStatement BindAlterSubscription(Binder& binder,
                                     AlterSubscriptionInfo& info) {
  using enum AlterSubscriptionInfo::Action;
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (!found.object) {
    return BindNotice(binder, kAlterSubscription, std::move(found.missing));
  }
  const auto& subscription = *found.object;
  const auto& role = binder.CheckAs();
  CheckSubscription(binder, subscription);
  RequireDistinct(info.publications);
  auto options = [&] -> SubscriptionOptions {
    switch (info.action) {
      case SetPublication:
      case AddPublication:
      case DropPublication:
        return ParseOptions(info.options, kPublicationOptions);
      case RefreshPublication:
        return ParseOptions(info.options, Allowed::CopyData);
      case Skip:
        return ParseOptions(info.options, Allowed::Lsn);
      case SetOptions:
        return ParseOptions(info.options, kSetOptions);
      case Enable:
      case Disable:
      case SetConnection:
        return {};
    }
  }();
  if (info.action == SetConnection) {
    const auto* owner = binder.View().Role(subscription.header.owner, 0);
    CheckServerFiles(role, info.connection);
    CheckConnection(
      info.connection,
      subscription.As<SubscriptionDefinition>().password_required &&
        !(owner && owner->superuser));
  } else if (info.action == SetOptions) {
    RequirePassword(role, options.password_required.value_or(true));
  } else if (info.action == Skip && !role.superuser) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("must be superuser to skip transaction"));
  }
  const auto oid = subscription.header.oid;
  Writes(binder, oid);
  return BindRun(
    binder, kAlterSubscription,
    [oid, info, options = std::move(options)](ClientContext& context) {
      AlterSubscription(context, oid, info, options);
    });
}

BoundStatement BindDropSubscriptions(Binder& binder,
                                     std::vector<Oid> subscriptions) {
  for (const auto oid : subscriptions) {
    CheckSubscription(binder, binder.View().Get(oid));
  }
  return BindRun(
    binder, "DROP",
    [subscriptions = std::move(subscriptions)](ClientContext& context) {
      for (const auto oid : subscriptions) {
        const auto& subscription = context.View().Find(oid);
        if (!subscription) {
          sdb::catalog::ThrowConcurrentUpdate();
        }
        const auto& dropped = *subscription;
        const bool has_slot =
          !dropped.As<SubscriptionDefinition>().slot.empty();
        if (has_slot) {
          sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
            "DROP SUBSCRIPTION");
        }
        Change change{context};
        change.Drop(oid);
        std::move(change).Apply();
        if (has_slot) {
          auto& state =
            dropped.RunningAs<sdb::replication::SubscriptionState>();
          state.Pause();
          absl::Cleanup resume = [&] { state.Resume(); };
          DropSlot(context, dropped);
          std::move(resume).Cancel();
        }
      }
    });
}

}  // namespace duckdb
