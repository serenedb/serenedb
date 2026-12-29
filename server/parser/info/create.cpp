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

#include "server/parser/info/create.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/info/create_database.hpp"
#include "server/parser/info/create_dictionary.hpp"
#include "server/parser/info/create_index.hpp"
#include "server/parser/info/create_job.hpp"
#include "server/parser/info/create_role.hpp"
#include "server/parser/info/create_schema.hpp"
#include "server/parser/info/create_secret.hpp"
#include "server/parser/info/create_sequence.hpp"
#include "server/parser/info/create_server.hpp"
#include "server/parser/info/create_subscription.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/info/create_tablespace.hpp"
#include "server/parser/info/create_trigger.hpp"
#include "server/parser/info/create_type.hpp"
#include "server/parser/info/create_view.hpp"

namespace duckdb {
namespace {

std::string Names(const std::vector<Identifier>& names) {
  return absl::StrJoin(names, ", ", SQLIdentifierFormatter{});
}

std::string TypeWithCollation(const LogicalType& type, bool serial) {
  if (serial) {
    return type.id() == LogicalTypeId::BIGINT     ? "bigserial"
           : type.id() == LogicalTypeId::SMALLINT ? "smallserial"
                                                  : "serial";
  }
  auto sql = type.ToString();
  const auto& info = type.GetTypeInfo();
  if (info.type == LogicalTypeInfoType::STRING_TYPE_INFO) {
    if (const auto& collation = downCast<StringTypeInfo>(info).collation;
        !collation.empty()) {
      absl::StrAppend(&sql, " COLLATE ", SQLIdentifier::ToString(collation));
    }
  }
  return sql;
}

std::string With(const auto& options) {
  return options.empty() ? std::string{}
                         : absl::StrCat(" WITH (", ToString(options), ")");
}

std::string Clause(std::string_view keyword, const Identifier& name) {
  return name.empty()
           ? std::string{}
           : absl::StrCat(" ", keyword, " ", SQLIdentifier::ToString(name));
}

std::string Clause(std::string_view keyword, const RoleSpec& role) {
  return role.empty() ? std::string{}
                      : absl::StrCat(" ", keyword, " ", role.ToString());
}

std::string Clause(std::string_view keyword,
                   const std::shared_ptr<const ParsedExpression>& expression) {
  return expression ? absl::StrCat(" ", keyword, " ", expression->ToString())
                    : std::string{};
}

std::string Stages(const ParsedExpression& stages) {
  std::vector<std::string> chain;
  const auto* first = &stages;
  while (first->GetExpressionClass() == ExpressionClass::FUNCTION) {
    const auto& pipe = downCast<FunctionExpression>(*first);
    const auto& sides = pipe.GetArguments();
    if (!pipe.IsOperator() || pipe.FunctionName() != "|" || sides.size() != 2) {
      break;
    }
    chain.push_back(sides.back().GetExpression().ToString());
    first = &sides.front().GetExpression();
  }
  chain.push_back(first->ToString());
  absl::c_reverse(chain);
  return absl::StrJoin(chain, " | ");
}

}  // namespace

std::string ToString(const ParsedOptions& options) {
  return absl::StrJoin(options, ", ", [](std::string* out, const auto& option) {
    absl::StrAppend(out, SQLLabel::ToString(option.first));
    if (option.second) {
      absl::StrAppend(out, " = ", option.second->ToString());
    }
  });
}

std::string ToString(const sdb::catalog::Options& options) {
  return absl::StrJoin(options, ", ", [](std::string* out, const auto& option) {
    absl::StrAppend(out, SQLLabel::ToString(option.first));
    if (!option.second.IsNull()) {
      absl::StrAppend(out, " = ", option.second.ToSQLString());
    }
  });
}

std::string CreateInfo::Head(std::string_view noun) const {
  return absl::StrCat(
    "CREATE ",
    on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "OR REPLACE " : "",
    temporary ? "TEMPORARY " : "", noun,
    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? " IF NOT EXISTS" : "",
    name.empty() ? "" : " ", name.empty() ? std::string{} : name.ToString());
}

std::string ParsedColumn::ToString() const {
  using Content = sdb::catalog::Column::Content;
  auto sql = SQLIdentifier::ToString(name);
  if (type.id() != LogicalTypeId::ANY) {
    absl::StrAppend(&sql, " ", TypeWithCollation(type, serial));
  }
  if (content == Content::Default) {
    absl::StrAppend(&sql, " DEFAULT(", value->ToString(), ")");
  } else if (content != Content::Plain) {
    absl::StrAppend(&sql, " GENERATED ALWAYS AS(", value->ToString(), ")",
                    content == Content::Stored ? " STORED" : "");
  }
  if (compression != CompressionType::COMPRESSION_AUTO) {
    absl::StrAppend(&sql, " USING COMPRESSION ",
                    CompressionTypeToString(compression));
    if (compression_level != 0) {
      absl::StrAppend(&sql, "(compression_level = ", compression_level, ")");
    }
  }
  return sql;
}

std::string ParsedConstraint::ToString(Place place) const {
  using Type = sdb::catalog::Constraint::Type;
  const std::string_view space = place == Place::Alone ? " " : "";
  auto sql = name.empty() ? std::string{}
                          : absl::StrCat("CONSTRAINT ",
                                         SQLIdentifier::ToString(name), " ");
  switch (type) {
    case Type::NotNull:
      absl::StrAppend(&sql, "NOT NULL");
      if (place == Place::Alone && !columns.empty()) {
        absl::StrAppend(&sql, " ", Names(columns));
      }
      break;
    case Type::Check:
      absl::StrAppend(&sql, "CHECK", space, "(", check->ToString(), ")");
      break;
    case Type::Unique:
    case Type::Primary:
      absl::StrAppend(&sql, type == Type::Primary ? "PRIMARY KEY" : "UNIQUE");
      if (place != Place::Column) {
        absl::StrAppend(&sql, space, "(", Names(columns), ")");
      }
      if (check_mode != ConstraintCheckMode::DEFAULT) {
        absl::StrAppend(&sql, " ", magic_enum::enum_name(check_mode));
      }
      break;
    case Type::Foreign:
      if (place != Place::Column) {
        absl::StrAppend(&sql, "FOREIGN KEY (", Names(columns), ") ");
      }
      absl::StrAppend(&sql, "REFERENCES ", referenced_table.ToString());
      if (!referenced_columns.empty()) {
        absl::StrAppend(&sql, "(", Names(referenced_columns), ")");
      }
      break;
  }
  return absl::StrCat(sql, validated ? "" : " NOT VALID");
}

std::string ParsedSortKey::ToString() const {
  return absl::StrCat(expression->ToString(),
                      order == OrderType::ASCENDING    ? " ASC"
                      : order == OrderType::DESCENDING ? " DESC"
                                                       : "",
                      nulls == OrderByNullType::ORDER_DEFAULT ? "" : " ",
                      nulls == OrderByNullType::ORDER_DEFAULT
                        ? std::string_view{}
                        : magic_enum::enum_name(nulls));
}

std::string CreateTableInfo::ToString() const {
  using Type = sdb::catalog::Constraint::Type;
  std::vector<std::string> elements;
  elements.reserve(columns.size() + constraints.size());
  irs::containers::FlatHashMap<std::string_view, size_t> positions;
  positions.reserve(constraints.empty() ? 0 : columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    const auto& column = columns[i];
    elements.push_back(query ? SQLIdentifier::ToString(column.name)
                             : column.ToString());
    if (!constraints.empty()) {
      positions.emplace(column.name, i);
    }
  }
  for (const auto& constraint : constraints) {
    const bool on_column =
      constraint.columns.size() == 1 &&
      (constraint.type == Type::NotNull || constraint.type == Type::Unique ||
       constraint.type == Type::Primary);
    const auto it =
      on_column ? positions.find(constraint.columns.front()) : positions.end();
    if (it == positions.end()) {
      elements.push_back(constraint.ToString(ParsedConstraint::Place::Table));
    } else if (constraint.type != Type::NotNull ||
               !columns[it->second].serial) {
      absl::StrAppend(&elements[it->second], " ",
                      constraint.ToString(ParsedConstraint::Place::Column));
    }
  }
  auto sql = Head("TABLE");
  if (!query || !elements.empty()) {
    absl::StrAppend(&sql, "(", absl::StrJoin(elements, ", "), ")");
  }
  if (!partition.empty()) {
    absl::StrAppend(&sql, " PARTITIONED BY (",
                    absl::StrJoin(partition, ", ", ToStringFormatter{}), ")");
  }
  if (!sort.empty()) {
    absl::StrAppend(&sql, " SORTED BY (",
                    absl::StrJoin(sort, ", ", ToStringFormatter{}), ")");
  }
  absl::StrAppend(&sql, With(options), Clause("TABLESPACE", tablespace));
  if (query) {
    absl::StrAppend(&sql, " AS ", query->ToString(),
                    with_data ? "" : " WITH NO DATA");
  }
  return absl::StrCat(sql, ";");
}

bool IsTableStorageParameter(std::string_view name) {
  static constexpr std::string_view kParameters[] = {
    "autovacuum_analyze_scale_factor",
    "autovacuum_analyze_threshold",
    "autovacuum_enabled",
    "autovacuum_freeze_max_age",
    "autovacuum_freeze_min_age",
    "autovacuum_freeze_table_age",
    "autovacuum_multixact_freeze_max_age",
    "autovacuum_multixact_freeze_min_age",
    "autovacuum_multixact_freeze_table_age",
    "autovacuum_vacuum_cost_delay",
    "autovacuum_vacuum_cost_limit",
    "autovacuum_vacuum_insert_scale_factor",
    "autovacuum_vacuum_insert_threshold",
    "autovacuum_vacuum_max_threshold",
    "autovacuum_vacuum_scale_factor",
    "autovacuum_vacuum_threshold",
    "fillfactor",
    "log_autovacuum_min_duration",
    "parallel_workers",
    "toast_tuple_target",
    "user_catalog_table",
    "vacuum_index_cleanup",
    "vacuum_max_eager_freeze_failure_rate",
    "vacuum_truncate",
  };
  absl::ConsumePrefix(&name, "toast.");
  return absl::c_binary_search(kParameters, name);
}

bool IsIndexStorageParameter(std::string_view name) {
  static constexpr std::string_view kParameters[] = {
    "autosummarize",   "buffering",  "deduplicate_items",
    "fastupdate",      "fillfactor", "gin_pending_list_limit",
    "pages_per_range",
  };
  return absl::c_binary_search(kParameters, name);
}

void RequireIndexStorageParameter(std::string_view name) {
  if (!IsIndexStorageParameter(name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized parameter \"", name, "\""));
  }
}

void RequireTableAccessMethod(const Identifier& name) {
  if (name != "heap" && name != "iresearch") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("access method \"", name, "\" does not exist"));
  }
}

void RequireStorage(const Identifier& name) {
  if (!name.empty() && name != "plain" && name != "external" &&
      name != "extended" && name != "main") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid storage type \"", name, "\""));
  }
}

void RequireViewOption(std::string_view name) {
  if (name != "security_invoker") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized parameter \"", name, "\""));
  }
}

bool ParseViewOption(std::string_view name, const Value& value) {
  RequireViewOption(name);
  return ParseBoolOption(name, value);
}

bool ParseBoolOption(std::string_view name, const Value& value) {
  const auto text = value.IsNull() ? std::string{"null"} : value.ToString();
  bool on = false;
  if (absl::StripAsciiWhitespace(text) != text ||
      !TryCastStringBool(text.data(), text.size(), on, false)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for boolean option \"", name, "\": ", text));
  }
  return on;
}

std::string CreateViewInfo::ToString() const {
  return absl::StrCat(Head(secure ? "SECURE VIEW" : "VIEW"),
                      columns.empty() ? "" : " (", Names(columns),
                      columns.empty() ? "" : ")",
                      security_invoker ? " WITH (security_invoker = true)" : "",
                      " AS ", query->ToString(), ";");
}

std::string ParsedIndexKey::ToString() const {
  const bool stands_alone = [&] {
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        return downCast<ColumnRefExpression>(*expression)
                 .ColumnNames()
                 .size() == 1;
      case ExpressionClass::FUNCTION:
        return !downCast<FunctionExpression>(*expression).IsOperator();
      default:
        return expression->GetExpressionType() ==
               ExpressionType::OPERATOR_COALESCE;
    }
  }();
  auto sql = absl::StrCat(stands_alone ? "" : "(", expression->ToString(),
                          stands_alone ? "" : ")");
  if (opclass) {
    absl::StrAppend(&sql, " ", opclass->ToString());
  }
  if (options) {
    absl::StrAppend(&sql, " (", duckdb::ToString(*options), ")");
  }
  absl::StrAppend(&sql, order == OrderType::ASCENDING    ? " ASC"
                        : order == OrderType::DESCENDING ? " DESC"
                                                         : "");
  if (nulls != OrderByNullType::ORDER_DEFAULT) {
    absl::StrAppend(&sql, " ", magic_enum::enum_name(nulls));
  }
  return sql;
}

std::string CreateIndexInfo::ToString() const {
  auto sql = absl::StrCat(Head(unique ? "UNIQUE INDEX" : "INDEX"), " ON ",
                          relation.ToString());
  if (!method.empty()) {
    absl::StrAppend(&sql, " USING ", SQLIdentifier::ToString(method));
  }
  if (!keys.empty()) {
    absl::StrAppend(&sql, " (", absl::StrJoin(keys, ", ", ToStringFormatter{}),
                    ")");
  }
  if (!included.empty()) {
    absl::StrAppend(&sql, " INCLUDE (",
                    absl::StrJoin(included, ", ", ToStringFormatter{}), ")");
  }
  return absl::StrCat(sql, With(options), Clause("TABLESPACE", tablespace),
                      Clause("WHERE", predicate), ";");
}

std::string SequenceOptions::ToString() const {
  std::string sql;
  if (type) {
    absl::StrAppend(&sql, " AS ", type->ToString());
  }
  if (increment) {
    absl::StrAppend(&sql, " INCREMENT BY ", *increment);
  }
  if (min) {
    absl::StrAppend(&sql, " MINVALUE ", *min);
  } else if (no_min) {
    absl::StrAppend(&sql, " NO MINVALUE");
  }
  if (max) {
    absl::StrAppend(&sql, " MAXVALUE ", *max);
  } else if (no_max) {
    absl::StrAppend(&sql, " NO MAXVALUE");
  }
  if (start) {
    absl::StrAppend(&sql, " START ", *start);
  }
  if (cache) {
    absl::StrAppend(&sql, " CACHE ", *cache);
  }
  if (cycle) {
    absl::StrAppend(&sql, *cycle ? " CYCLE" : " NO CYCLE");
  }
  if (owned_by) {
    absl::StrAppend(&sql, " OWNED BY ",
                    owned_by->column.empty() ? "NONE" : owned_by->ToString());
  }
  return sql;
}

std::string CreateSequenceInfo::ToString() const {
  return absl::StrCat(Head("SEQUENCE"), options.ToString(), ";");
}

LogicalType EnumOf(std::span<const std::string_view> labels) {
  Vector values{LogicalType::VARCHAR, labels.size()};
  auto writer = FlatVector::Writer<string_t>(values, labels.size());
  for (const auto label : labels) {
    writer.WriteValue(string_t{label});
  }
  return LogicalType::ENUM(values, labels.size());
}

std::string CreateTypeInfo::ToString() const {
  if (values) {
    return absl::StrCat(Head("TYPE"), " AS ENUM (", values->ToString(), ");");
  }
  if (!domain) {
    return absl::StrCat(Head("TYPE"), " AS ", type.ToString(), ";");
  }
  auto sql = absl::StrCat(Head("DOMAIN"), " AS ",
                          TypeWithCollation(type, /*serial=*/false),
                          Clause("DEFAULT", domain->default_value));
  for (const auto& constraint : domain->constraints) {
    absl::StrAppend(&sql, " ",
                    constraint.ToString(ParsedConstraint::Place::Column));
  }
  return absl::StrCat(sql, ";");
}

std::string CreateTriggerInfo::ToString() const {
  auto sql = absl::StrCat(Head("TRIGGER"), " ", magic_enum::enum_name(timing),
                          " ", magic_enum::enum_name(event));
  if (!columns.empty()) {
    absl::StrAppend(&sql, " OF ", Names(columns));
  }
  absl::StrAppend(&sql, " ON ", table.ToString());
  if (!new_table.empty() || !old_table.empty()) {
    absl::StrAppend(&sql, " REFERENCING", Clause("OLD TABLE AS", old_table),
                    Clause("NEW TABLE AS", new_table));
  }
  return absl::StrCat(sql, " FOR EACH ", magic_enum::enum_name(for_each), " ",
                      body->ToString(), ";");
}

std::string CreateSchemaInfo::ToString() const {
  return absl::StrCat(Head("SCHEMA"), Clause("AUTHORIZATION", owner),
                      With(options), ";");
}

std::string DatabaseOptions::ToString() const {
  std::string sql;
  if (allow_connections) {
    absl::StrAppend(&sql, " ALLOW_CONNECTIONS ",
                    *allow_connections ? "TRUE" : "FALSE");
  }
  if (connection_limit) {
    absl::StrAppend(&sql, " CONNECTION LIMIT ", *connection_limit);
  }
  return sql;
}

std::string CreateDatabaseInfo::ToString() const {
  return absl::StrCat(Head("DATABASE"), Clause("OWNER", owner),
                      limits.ToString(), With(options),
                      Clause("TABLESPACE =", tablespace), ";");
}

std::string CreateServerInfo::ToString() const {
  auto sql = Head("SERVER");
  if (!type.empty()) {
    absl::StrAppend(&sql, " TYPE ", SQLString::ToString(type));
  }
  if (!version.empty()) {
    absl::StrAppend(&sql, " VERSION ", SQLString::ToString(version));
  }
  absl::StrAppend(&sql, " FOREIGN DATA WRAPPER ",
                  SQLIdentifier::ToString(wrapper));
  if (!options.empty()) {
    absl::StrAppend(
      &sql, " OPTIONS (",
      absl::StrJoin(options, ", ",
                    [](std::string* out, const ServerOption& option) {
                      absl::StrAppend(out, SQLLabel::ToString(option.name), " ",
                                      SQLString::ToString(option.value));
                    }),
      ")");
  }
  return absl::StrCat(sql, ";");
}

std::string ParsedSchedule::ToString() const {
  auto sql =
    absl::StrCat(magic_enum::enum_name(kind), " (", interval->ToString(), ")");
  if (offset) {
    absl::StrAppend(&sql, " OFFSET (", offset->ToString(), ")");
  }
  if (randomize) {
    absl::StrAppend(&sql, " RANDOMIZE FOR (", randomize->ToString(), ")");
  }
  return absl::StrCat(sql, concurrent ? " CONCURRENT" : "");
}

std::string CreateJobInfo::ToString() const {
  return absl::StrCat(Head("JOB"), " ", schedule.ToString(),
                      suspended ? " SUSPENDED" : "", " AS ",
                      quoted ? SQLString::ToString(script) : script, ";");
}

std::string RoleAttributes::ToString() const {
  std::string sql;
  for (const auto& [option, keyword] : sdb::catalog::kRoleOptions) {
    if (Has(set, option)) {
      absl::StrAppend(&sql, " ", keyword);
    } else if (Has(clear, option)) {
      absl::StrAppend(&sql, " NO", keyword);
    }
  }
  if (connection_limit) {
    absl::StrAppend(&sql, " CONNECTION LIMIT ", *connection_limit);
  }
  if (valid_until) {
    absl::StrAppend(
      &sql, " VALID UNTIL ",
      SQLString::ToString(Value::TIMESTAMPTZ(*valid_until).ToString()));
  }
  if (password) {
    absl::StrAppend(&sql, " PASSWORD ",
                    null_password ? "NULL" : SQLString::ToString(*password));
  }
  return sql;
}

std::string CreateRoleInfo::ToString() const {
  auto sql = absl::StrCat(Head("ROLE"), " WITH", attributes.ToString());
  if (!in_roles.empty()) {
    absl::StrAppend(&sql, " IN ROLE ", RoleSpec::ToString(in_roles));
  }
  if (!members.empty()) {
    absl::StrAppend(&sql, " ROLE ", RoleSpec::ToString(members));
  }
  if (!admins.empty()) {
    absl::StrAppend(&sql, " ADMIN ", RoleSpec::ToString(admins));
  }
  return absl::StrCat(sql, ";");
}

std::string CreateSecretInfo::ToString() const {
  std::vector<std::string> elements;
  const auto add = [&](std::string_view keyword,
                       const std::shared_ptr<const ParsedExpression>& value) {
    if (value) {
      elements.push_back(absl::StrCat(keyword, " ", value->ToString()));
    }
  };
  add("TYPE", type);
  add("PROVIDER", provider);
  add("SCOPE", scope);
  for (const auto& [option, value] : options) {
    add(SQLLabel::ToString(option), value);
  }
  return absl::StrCat(Head(persistent ? "PERSISTENT SECRET" : "SECRET"), " (",
                      absl::StrJoin(elements, ", "), ");");
}

std::string CreateSubscriptionInfo::ToString() const {
  return absl::StrCat(
    Head("SUBSCRIPTION"), " CONNECTION ", SQLString::ToString(connection),
    " PUBLICATION ",
    absl::StrJoin(publications, ", ", SQLIdentifierFormatter{}), With(options),
    ";");
}

std::string CreateTablespaceInfo::ToString() const {
  return absl::StrCat(Head("TABLESPACE"), Clause("OWNER", owner), " LOCATION ",
                      SQLString::ToString(location), ";");
}

std::string CreateDictionaryInfo::ToString() const {
  return absl::StrCat(Head("TEXT SEARCH DICTIONARY"), " AS ", Stages(*stages),
                      With(options), ";");
}

}  // namespace duckdb
