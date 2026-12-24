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

#include "catalog/print.h"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/type_visitor.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/parsed_data/alter_object_info.hpp>
#include <iresearch/parser/parsed_data/alter_role_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/attach_info.hpp>
#include <iresearch/parser/parsed_data/create_database_info.hpp>
#include <iresearch/parser/parsed_data/create_dictionary_info.hpp>
#include <iresearch/parser/parsed_data/create_function_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_job_info.hpp>
#include <iresearch/parser/parsed_data/create_role_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_secret_info.hpp>
#include <iresearch/parser/parsed_data/create_sequence_info.hpp>
#include <iresearch/parser/parsed_data/create_server_info.hpp>
#include <iresearch/parser/parsed_data/create_subscription_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_tablespace_info.hpp>
#include <iresearch/parser/parsed_data/create_trigger_info.hpp>
#include <iresearch/parser/parsed_data/create_type_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/grant_info.hpp>
#include <iresearch/parser/parsed_data/object_name.hpp>
#include <iresearch/parser/parser_options.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/catalog/oids.hpp>
#include <iresearch/pg/conninfo.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/current_names.h"
#include "catalog/names.h"
#include "catalog/role_option.h"
#include "catalog/secret.h"
#include "catalog/source.h"
#include "query/config_variable_names.h"
#include "search/search_analyzer_impl.h"

namespace sdb::catalog {
namespace {

using duckdb::Identifier;
using duckdb::ObjectType;
using duckdb::ParsedConstraint;
using duckdb::SQLIdentifier;
using duckdb::SQLString;

constexpr std::string_view kEnd = ";\n";

std::string TextOf(const auto& statement) {
  auto text = statement.ToString();
  SDB_ASSERT(text.ends_with(';'));
  text.pop_back();
  return text;
}

std::string NameOfPart(const Object& object, Oid part) {
  const auto& header = object.header;
  if (part == 0 || part == header.oid) {
    return header.name;
  }
  const auto array_type = [&] -> Oid {
    if (const auto* table = object.If<TableDefinition>()) {
      return table->array_type;
    }
    if (const auto* view = object.If<ViewDefinition>()) {
      return view->array_type;
    }
    const auto* type = object.If<TypeDefinition>();
    return type ? type->array_type : 0;
  }();
  if (part == array_type) {
    return absl::StrCat("_", header.name);
  }
  if (const auto* table = object.If<TableDefinition>()) {
    const auto it =
      absl::c_find_if(table->constraints, [&](const Constraint& constraint) {
        return constraint.index == part || constraint.oid == part;
      });
    if (it != table->constraints.end()) {
      return it->name;
    }
  }
  return header.name;
}

std::vector<Identifier> NamesIn(const CatalogView& view, const Object& relation,
                                std::span<const Oid> columns) {
  std::vector<Identifier> names;
  names.reserve(columns.size());
  for (const auto column : columns) {
    if (const auto name = CurrentColumnName(view, relation, column);
        !name.empty()) {
      names.emplace_back(name);
    }
  }
  return names;
}

duckdb::LogicalType WithNames(const Printer& printer,
                              const duckdb::LogicalType& type) {
  if (const auto oid = type.Oid(); oid != 0) {
    const auto& object = printer.View().Holding(oid);
    if (!object || (IsBuiltin(oid) && object->header.name != type.Name())) {
      return type;
    }
    const auto* definition = object->If<TypeDefinition>();
    const auto collation = duckdb::StringType::GetCollation(type);
    const bool has_own_collation =
      collation.empty() || !definition ||
      collation != duckdb::StringType::GetCollation(definition->type);
    return (has_own_collation
              ? type
              : duckdb::LogicalType::VARCHAR_COLLATION(type, {}))
      .WithOid(oid, printer.NameOf(*object, oid).ToString(), type.ArrayOid());
  }
  if (type.IsNamed()) {
    return type;
  }
  return duckdb::TypeVisitor::ReplaceChildren(
    type, [&](const duckdb::LogicalType& child) {
      return WithNames(printer, child);
    });
}

duckdb::LogicalType WithSqlNames(const Printer& printer,
                                 const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::LIST && !type.IsNamed() &&
      type.HasParameters()) {
    return duckdb::LogicalType::LIST(
      WithSqlNames(printer, duckdb::ListType::GetChildType(type)));
  }
  const auto* builtin = IsBuiltin(type.Oid())
                          ? irs::pg::FindBaseType(irs::pg::CatalogTypeOid(type))
                          : nullptr;
  if (!builtin || builtin->oid >= static_cast<int64_t>(irs::pg::kMinSystem) ||
      irs::pg::BuiltinLogicalType(*builtin) != type) {
    return WithNames(printer, type);
  }
  const auto name = irs::pg::SqlTypeName(builtin->oid);
  return type.WithOid(
    static_cast<Oid>(builtin->oid),
    name.empty() ? SQLIdentifier::ToString(builtin->name) : std::string{name});
}

template<typename Tree>
std::shared_ptr<const Tree> Current(const Printer& printer,
                                    const std::shared_ptr<const Tree>& stored,
                                    const Object* owner = nullptr) {
  return stored ? std::shared_ptr<const Tree>{WithCurrentNames(printer, *stored,
                                                               owner)}
                : nullptr;
}

ObjectType ObjectTypeOf(Kind kind) noexcept {
  switch (kind) {
    using enum ObjectType;
    case Kind::View:
      return View;
    case Kind::Sequence:
      return Sequence;
    case Kind::Index:
      return Index;
    case Kind::Type:
      return Type;
    case Kind::Function:
      return Function;
    case Kind::Dictionary:
      return Dictionary;
    case Kind::Job:
      return Job;
    case Kind::Trigger:
      return Trigger;
    case Kind::Schema:
      return Schema;
    case Kind::Database:
      return Database;
    case Kind::Server:
      return Server;
    case Kind::Wrapper:
      return Wrapper;
    case Kind::Tablespace:
      return Tablespace;
    case Kind::Role:
      return Role;
    case Kind::Secret:
      return Secret;
    case Kind::Subscription:
      return Subscription;
    default:
      return Table;
  }
}

ObjectType ObjectTypeOf(const Object& object) noexcept {
  if (const auto* type = object.If<TypeDefinition>()) {
    return type->domain ? ObjectType::Domain : ObjectType::Type;
  }
  if (const auto* function = object.If<FunctionDefinition>()) {
    switch (function->type) {
      using Type = FunctionDefinition::Type;
      case Type::Function:
        return ObjectType::Function;
      case Type::Procedure:
        return ObjectType::Procedure;
      case Type::ScalarMacro:
        return ObjectType::Macro;
      case Type::TableMacro:
        return ObjectType::TableMacro;
    }
  }
  return ObjectTypeOf(object.header.kind);
}

std::vector<duckdb::LogicalType> ArgumentsOf(const Printer& printer,
                                             const Object& function) {
  std::vector<duckdb::LogicalType> types;
  if (const auto* definition = function.If<FunctionDefinition>()) {
    types.reserve(definition->parameters.size());
    for (const auto& parameter : definition->parameters) {
      if (parameter.IsInput()) {
        types.push_back(parameter.type ? WithSqlNames(printer, *parameter.type)
                                       : duckdb::LogicalType::UNKNOWN);
      }
    }
  }
  return types;
}

duckdb::AlterTarget TargetOf(const Printer& printer, const Object& object) {
  duckdb::AlterTarget target{.type = ObjectTypeOf(object)};
  target.object.name = printer.NameOf(object);
  if (target.type == ObjectType::Function ||
      target.type == ObjectType::Procedure) {
    target.object.arguments = ArgumentsOf(printer, object);
  }
  return target;
}

template<typename Info>
Info Named(const Printer& printer, const Object& object) {
  Info info;
  info.name = printer.SubjectOf(object);
  info.temporary = info.name.temporary && info.name.schema.empty();
  return info;
}

Identifier TablespaceOf(const CatalogView& view, Oid tablespace) {
  const auto& object = view.Find(tablespace);
  return object && !IsBuiltin(object->header.oid)
           ? Identifier{object->header.name}
           : Identifier{};
}

std::unique_ptr<duckdb::ParsedExpression> OptionValue(
  const duckdb::Value& value) {
  if (value.type().IsNumeric() && !value.IsNull()) {
    return duckdb::ConstantExpression::Number(value.ToString());
  }
  return duckdb::ConstantExpression::FromValue(value);
}

duckdb::RoleSpec RoleOf(const CatalogView& view, Oid role) {
  const auto& object = view.Find(role);
  return duckdb::RoleSpec{object ? Identifier{object->header.name}
                                 : Identifier{"public"}};
}

void WriteValueAsKeyword(std::unique_ptr<duckdb::ParsedExpression>& node) {
  if (node->GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
    const auto& names = node->Cast<duckdb::ColumnRefExpression>().ColumnNames();
    if (names.size() == 1 && names.front() == "value") {
      node = duckdb::ConstantExpression::FromLiteral(
        {duckdb::LiteralKind::NUMERIC, "VALUE"});
    }
    return;
  }
  for (auto& child : node->ChildrenMutable()) {
    WriteValueAsKeyword(child);
  }
}

ParsedConstraint Parsed(const Printer& printer, const DomainCheck& check) {
  auto expression = WithCurrentNames(printer, *check.expression);
  WriteValueAsKeyword(expression);
  return {
    .type = Constraint::Type::Check,
    .validated = check.validated,
    .check = std::move(expression),
  };
}

ParsedConstraint Parsed(const Printer& printer, const Constraint& constraint,
                        std::vector<Identifier> columns) {
  ParsedConstraint parsed{
    .type = constraint.type,
    .validated = constraint.validated,
    .check_mode = constraint.check_mode,
    .columns = std::move(columns),
    .check = Current(printer, constraint.check),
  };
  if (constraint.type == Constraint::Type::Foreign) {
    const auto& view = printer.View();
    const auto& referenced = view.Get(constraint.referenced_table);
    parsed.referenced_table = printer.NameOf(referenced);
    parsed.referenced_columns =
      NamesIn(view, referenced, constraint.referenced_columns);
  }
  return parsed;
}

ParsedConstraint Parsed(const Printer& printer, const Header& table,
                        const ColumnNames& names,
                        const Constraint& constraint) {
  std::vector<Identifier> columns;
  columns.reserve(constraint.columns.size());
  for (const auto column : constraint.columns) {
    columns.emplace_back(names.at(column));
  }
  auto parsed = Parsed(printer, constraint, std::move(columns));
  if (constraint.name != DefaultConstraintName(table, names, constraint)) {
    parsed.name = constraint.name;
  }
  return parsed;
}

bool IsLate(const Constraint& constraint, Script part) noexcept {
  return !constraint.validated ||
         (part == Script::BeforeRows &&
          constraint.type == Constraint::Type::Foreign);
}

std::string LateConstraints(const Printer& printer, const Object& object,
                            Script part) {
  if (const auto* table = object.If<TableDefinition>()) {
    const auto is_late = [&](const Constraint& constraint) {
      return IsLate(constraint, part);
    };
    if (absl::c_none_of(table->constraints, is_late)) {
      return {};
    }
    const auto names = NamesOfColumns(*table);
    duckdb::AlterTableInfo info;
    info.target = TargetOf(printer, object);
    for (const auto& constraint : table->constraints) {
      if (is_late(constraint)) {
        info.actions.emplace_back(duckdb::AlterTableInfo::AddConstraint{
          Parsed(printer, object.header, names, constraint)});
      }
    }
    return TextOf(info);
  }
  std::string text;
  if (const auto* type = object.If<TypeDefinition>(); type && type->domain) {
    for (const auto& check : type->domain->checks) {
      if (check.validated) {
        continue;
      }
      auto constraint = Parsed(printer, check);
      constraint.name = check.name;
      duckdb::AlterDomainInfo info;
      info.target = TargetOf(printer, object);
      info.action =
        duckdb::AlterDomainInfo::AddConstraint{std::move(constraint)};
      absl::StrAppend(&text, text.empty() ? "" : kEnd, TextOf(info));
    }
  }
  return text;
}

std::string TableText(const Printer& printer, const Object& object,
                      Script part) {
  using enum Constraint::Type;
  const auto& table = object.As<TableDefinition>();
  auto info = Named<duckdb::CreateTableInfo>(printer, object);
  info.columns.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    info.columns.push_back({
      .name = column.name,
      .type = WithNames(printer, column.type),
      .value = Current(printer, column.value),
      .content = column.content,
      .compression_level = column.compression_level,
      .compression = column.compression,
    });
  }
  irs::containers::FlatHashSet<Oid> primary;
  for (const auto& constraint : table.constraints) {
    if (constraint.type == Primary) {
      primary.insert(constraint.columns.begin(), constraint.columns.end());
    }
  }
  const auto names = NamesOfColumns(table);
  info.constraints.reserve(table.constraints.size());
  for (const auto type : {NotNull, Primary, Unique, Check, Foreign}) {
    for (const auto& constraint : table.constraints) {
      if (constraint.type != type || IsLate(constraint, part)) {
        continue;
      }
      auto parsed = Parsed(printer, object.header, names, constraint);
      if (type != NotNull || !parsed.name.empty() ||
          !primary.contains(constraint.columns.front())) {
        info.constraints.push_back(std::move(parsed));
      }
    }
  }
  info.sort.reserve(table.sort.size());
  for (const auto& key : table.sort) {
    info.sort.emplace_back(Current(printer, key.expression), key.order,
                           key.nulls);
  }
  for (const auto& [name, value] : table.options) {
    info.options.emplace(name, OptionValue(value));
  }
  info.tablespace = TablespaceOf(printer.View(), table.tablespace);
  return TextOf(info);
}

std::vector<Identifier> NamesOf(std::span<const ViewColumn> columns) {
  std::vector<Identifier> names;
  names.reserve(columns.size());
  for (const auto& column : columns) {
    names.emplace_back(column.name);
  }
  return names;
}

std::vector<Identifier> ListedNames(const Printer& printer,
                                    const Object& object) {
  const auto& view = object.As<ViewDefinition>();
  std::vector<Identifier> given{view.names.begin(), view.names.end()};
  if (!view.has_star || given.empty()) {
    return given;
  }
  auto now = NamesOf(printer.ColumnsOf(object));
  return now.empty() || std::ranges::starts_with(now, given) ? given : now;
}

std::string ViewText(const Printer& printer, const Object& object) {
  const auto& view = object.As<ViewDefinition>();
  const auto& query = view.query.Get();
  auto info = Named<duckdb::CreateViewInfo>(printer, object);
  auto names = ListedNames(printer, object);
  if (!view.has_star && names.size() == view.columns.size()) {
    info.query = WithOutputNames(printer, *query, names, names.size());
  }
  if (!info.query) {
    bool renames_star = false;
    info.query = WithCurrentNames(printer, *query, renames_star);
    if (names.empty() && renames_star) {
      names = NamesOf(printer.ColumnsOf(object));
    }
    info.columns = std::move(names);
  }
  info.secure = view.secure;
  info.security_invoker = view.security_invoker;
  return TextOf(info);
}

std::string SequenceText(const Printer& printer, const Object& object,
                         Script part) {
  const auto& sequence = object.As<SequenceDefinition>();
  auto info = Named<duckdb::CreateSequenceInfo>(printer, object);
  auto& options = info.options;
  if (sequence.type.id() != duckdb::LogicalTypeId::BIGINT) {
    options.type = sequence.type;
  }
  options.increment = sequence.increment;
  options.min = sequence.min;
  options.max = sequence.max;
  options.start = sequence.start;
  if (sequence.cache != 1) {
    options.cache = static_cast<int64_t>(sequence.cache);
  }
  options.cycle = sequence.cycle;
  if (const auto& table = printer.View().Find(sequence.table);
      table && part == Script::Whole) {
    if (const auto* column =
          ColumnOf(table->As<TableDefinition>(), sequence.column)) {
      options.owned_by.emplace(printer.NameOf(*table),
                               Identifier{column->name});
    }
  }
  return TextOf(info);
}

std::string OwnerText(const Printer& printer, const Object& sequence) {
  const auto& definition = sequence.As<SequenceDefinition>();
  const auto& table = printer.View().Find(definition.table);
  const auto* column =
    table ? ColumnOf(table->As<TableDefinition>(), definition.column) : nullptr;
  if (!column) {
    return {};
  }
  duckdb::AlterSequenceInfo info;
  info.target = TargetOf(printer, sequence);
  info.owned_by.emplace(printer.NameOf(*table), Identifier{column->name});
  return TextOf(info);
}

std::string TypeText(const Printer& printer, const Object& object) {
  const auto& type = object.As<TypeDefinition>();
  auto info = Named<duckdb::CreateTypeInfo>(printer, object);
  info.type = WithNames(printer, type.type);
  if (!type.domain) {
    return TextOf(info);
  }
  auto& domain = info.domain.emplace();
  domain.default_value = Current(printer, type.domain->default_value);
  if (!domain.default_value && type.type.IsDomain() &&
      printer.View()
        .Get(type.type.Oid())
        .As<TypeDefinition>()
        .domain->default_value) {
    domain.default_value = duckdb::ConstantExpression::Null();
  }
  if (type.domain->not_null) {
    domain.constraints.emplace_back();
  }
  for (const auto& check : type.domain->checks) {
    if (check.validated) {
      domain.constraints.push_back(Parsed(printer, check));
      domain.constraints.back().name = check.name;
    }
  }
  return TextOf(info);
}

duckdb::ParsedFunction Signed(const Printer& printer,
                              const FunctionDefinition& function,
                              bool sql_names) {
  using Mode = Parameter::Mode;
  const auto named = [&](const duckdb::LogicalType& type) {
    return sql_names ? WithSqlNames(printer, type) : WithNames(printer, type);
  };
  duckdb::ParsedFunction parsed;
  bool has_outputs = false;
  parsed.parameters.reserve(function.parameters.size());
  for (const auto& parameter : function.parameters) {
    if (parameter.mode == Mode::Table) {
      continue;
    }
    has_outputs |= parameter.mode == Mode::Out || parameter.mode == Mode::InOut;
    parsed.parameters.push_back({
      .name = parameter.name,
      .type = parameter.type.transform(named),
      .default_value = Current(printer, parameter.default_value),
      .mode = parameter.mode,
    });
  }
  if (function.type == FunctionDefinition::Type::Procedure) {
    return parsed;
  }
  parsed.result.reserve(function.result.size());
  for (const auto& column : function.result) {
    parsed.result.emplace_back(column.name, named(column.type));
  }
  parsed.returns_set = function.returns_set;
  parsed.returns_table = function.returns_set && !has_outputs &&
                         !function.result.empty() &&
                         !function.result.front().name.empty();
  return parsed;
}

std::string FunctionText(const Printer& printer, const Object& object) {
  using Type = FunctionDefinition::Type;
  const auto& function = object.As<FunctionDefinition>();
  const bool is_macro =
    function.type == Type::ScalarMacro || function.type == Type::TableMacro;
  auto parsed = Signed(printer, function, !is_macro);
  auto& attributes = parsed.attributes;
  if (function.volatility != FunctionDefinition::Volatility::Volatile) {
    attributes.volatility = function.volatility;
  }
  if (function.strict) {
    attributes.strict = true;
  }
  if (function.security_definer) {
    attributes.security_definer = true;
  }
  attributes.search_path = function.search_path;
  std::visit(absl::Overload{
               [&](std::string_view body) { parsed.body = std::string{body}; },
               [&](const StoredExpression& body) {
                 parsed.body = Current(printer, body);
               },
               [&](const std::vector<StoredQuery>& body) {
                 auto& queries =
                   parsed.body.emplace<std::vector<StoredQuery>>();
                 queries.reserve(body.size());
                 for (const auto& query : body) {
                   queries.push_back(Current(printer, query));
                 }
               },
             },
             function.body);
  auto info = Named<duckdb::CreateFunctionInfo>(printer, object);
  info.type = function.type;
  if (!is_macro) {
    info.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
  }
  info.overloads.push_back(std::move(parsed));
  return TextOf(info);
}

std::string DictionaryText(const Printer& printer, const Object& object) {
  const auto& dictionary = object.As<DictionaryDefinition>();
  auto info = Named<duckdb::CreateDictionaryInfo>(printer, object);
  info.stages = Current(printer, dictionary.stages);
  const search::Features features{
    static_cast<irs::IndexFeatures>(dictionary.features)};
  for (const auto feature : features.Names()) {
    info.options.emplace(feature, nullptr);
  }
  return TextOf(info);
}

StoredExpression AttributeOf(const Printer& printer, const Object& index,
                             const auto& element, const auto& name_of) {
  if (element.expression) {
    return Current(printer, element.expression, &index);
  }
  return std::make_shared<duckdb::ColumnRefExpression>(
    Identifier{name_of(element.column)});
}

StoredExpression AttributeOf(const Printer& printer, const Object& index,
                             const auto& element) {
  return AttributeOf(printer, index, element, [&](Oid column) {
    const auto& view = printer.View();
    return CurrentColumnName(view, view.Get(index.header.parent), column);
  });
}

duckdb::ParsedIndexKey Parsed(const Printer& printer, const IndexKey& key,
                              StoredExpression attribute) {
  const bool descending = key.order == duckdb::OrderType::DESCENDING;
  const bool nulls_first = key.nulls == duckdb::OrderByNullType::NULLS_FIRST;
  duckdb::ParsedIndexKey parsed{
    .expression = std::move(attribute),
    .order = descending ? key.order : duckdb::OrderType::ORDER_DEFAULT,
    .nulls = descending != nulls_first ? key.nulls
                                       : duckdb::OrderByNullType::ORDER_DEFAULT,
  };
  if (const auto& dictionary = printer.View().Find(key.dictionary)) {
    parsed.opclass = printer.NameOf(*dictionary);
  } else if (!key.method.empty()) {
    parsed.opclass = duckdb::QualifiedName{Identifier{key.method}};
    parsed.options = key.options;
  }
  return parsed;
}

duckdb::ParsedIndexKey Parsed(const Printer&, const IncludedColumn& column,
                              StoredExpression attribute) {
  duckdb::ParsedIndexKey parsed{.expression = std::move(attribute)};
  Options options;
  if (column.compression != duckdb::CompressionType::COMPRESSION_AUTO) {
    options.emplace("compression",
                    absl::AsciiStrToLower(
                      duckdb::CompressionTypeToString(column.compression)));
  }
  if (column.compression_level != 0) {
    options.emplace("compression_level",
                    duckdb::Value::UTINYINT(column.compression_level));
  }
  if (column.distinct != irs::DistinctStats::None) {
    options.emplace("distinct", absl::AsciiStrToLower(
                                  magic_enum::enum_name(column.distinct)));
  }
  if (column.expression || !options.empty()) {
    parsed.opclass = duckdb::QualifiedName{Identifier{kIncludedKeyMethod}};
    parsed.options = std::move(options);
  }
  return parsed;
}

std::string AtPosition(const IndexDefinition& index, size_t position,
                       const auto& text) {
  if (position < index.keys.size()) {
    return text(index.keys[position]);
  }
  position -= index.keys.size();
  return position < index.included.size() ? text(index.included[position])
                                          : std::string{};
}

uint32_t RefreshInterval(const CatalogView& view, Oid index) {
  uint32_t milliseconds = 0;
  const auto& version = view.VersionOf(index);
  version.ForEachReference(index, Kind::Job, [&](const ReferenceKey& key) {
    const auto& schedule =
      version.Find(key.object)->As<JobDefinition>().schedule;
    milliseconds = static_cast<uint32_t>(
      std::clamp<int64_t>(duckdb::Interval::GetMilli(schedule.interval), 1,
                          std::numeric_limits<uint32_t>::max()));
  });
  return milliseconds;
}

std::string IndexText(const Printer& printer, const Object& object) {
  const auto& index = object.As<IndexDefinition>();
  const auto& view = printer.View();
  const auto& relation = view.Get(object.header.parent);
  duckdb::CreateIndexInfo info;
  info.name = duckdb::QualifiedName{Identifier{object.header.name}};
  info.relation = printer.SubjectOf(relation);
  info.method = kInvertedIndexTypeName;
  const auto names = CurrentColumnNames(view, relation);
  const auto parsed = [&](const auto& element) {
    return Parsed(printer, element,
                  AttributeOf(printer, object, element, [&](Oid column) {
                    const auto it = names.find(column);
                    return it == names.end() ? std::string_view{} : it->second;
                  }));
  };
  info.keys.reserve(index.keys.size());
  for (const auto& key : index.keys) {
    info.keys.push_back(parsed(key));
  }
  for (const auto& column : index.included) {
    (column.expression ? info.keys : info.included).push_back(parsed(column));
  }
  info.predicate = Current(printer, index.predicate, &object);
  info.options = index.options;
  if (relation.header.kind == Kind::View) {
    info.options.emplace(
      kReindexIntervalSetting,
      duckdb::Value::UINTEGER(RefreshInterval(view, object.header.oid)));
  }
  info.tablespace = TablespaceOf(view, index.tablespace);
  info.unique = index.unique;
  return TextOf(info);
}

std::string TriggerText(const Printer& printer, const Object& object) {
  const auto& trigger = object.As<TriggerDefinition>();
  const auto& table = printer.View().Get(object.header.parent);
  SDB_ASSERT(trigger.events.size() == 1);
  auto info = Named<duckdb::CreateTriggerInfo>(printer, object);
  info.table = printer.SubjectOf(table);
  info.columns = NamesIn(printer.View(), table, trigger.columns);
  info.new_table = trigger.new_table;
  info.old_table = trigger.old_table;
  info.body = Current(printer, trigger.body, &object);
  info.timing = trigger.timing;
  info.event = trigger.events.front();
  info.for_each = trigger.for_each;
  return TextOf(info);
}

std::string FiringText(const Printer& printer, const Object& object) {
  const auto firing = object.As<TriggerDefinition>().firing;
  if (firing == duckdb::TriggerFiring::ORIGIN) {
    return {};
  }
  duckdb::AlterTableInfo info;
  info.target.object.name =
    printer.NameOf(printer.View().Get(object.header.parent));
  info.actions.emplace_back(duckdb::AlterTableInfo::SetTriggerFiring{
    Identifier{object.header.name}, firing});
  return TextOf(info);
}

std::string JobText(const Printer& printer, const Object& object) {
  const auto& job = object.As<JobDefinition>();
  if (const auto* script = std::get_if<std::string>(&job.work)) {
    const auto info = Named<duckdb::CreateJobInfo>(printer, object);
    return absl::StrCat(info.Head("JOB"), " ", ScheduleText(job.schedule),
                        job.suspended ? " SUSPENDED" : "", " AS ",
                        job.quoted ? SQLString::ToString(*script) : *script);
  }
  duckdb::AlterJobInfo suspend;
  suspend.target = TargetOf(printer, object);
  suspend.suspended = true;
  auto text = absl::StrCat("ALTER ", suspend.target.ToString(),
                           " SET SCHEDULE ", ScheduleText(job.schedule));
  if (job.suspended) {
    absl::StrAppend(&text, kEnd, TextOf(suspend));
  }
  const auto& index = printer.View().Get(std::get<Oid>(job.work));
  if (index.header.name == object.header.name) {
    return text;
  }
  duckdb::RenameInfo rename;
  rename.target = std::move(suspend.target);
  rename.target.object.name = printer.NameOf(index);
  rename.new_name = object.header.name;
  return absl::StrCat(TextOf(rename), kEnd, text);
}

std::string DatabaseText(const Printer& printer, const Object& object) {
  const auto& database = object.As<DatabaseDefinition>();
  auto info = Named<duckdb::CreateDatabaseInfo>(printer, object);
  if (database.connection_limit != -1) {
    info.limits.connection_limit = database.connection_limit;
  }
  if (!database.allow_connections) {
    info.limits.allow_connections = false;
  }
  info.options = database.options;
  info.tablespace = TablespaceOf(printer.View(), database.tablespace);
  return TextOf(info);
}

std::string ServerText(const Printer& printer, const Object& object) {
  const auto& server = object.As<ServerDefinition>();
  const auto& view = printer.View();
  std::vector<duckdb::ServerOption> options;
  options.reserve(server.options.size() + 1);
  for (const auto& [name, value] : OptionsOf(view, server)) {
    if (!IsPassword(server, name)) {
      options.emplace_back(name, value.ToString());
    }
  }
  if (!IsSession(object.header.oid)) {
    duckdb::CreateServerInfo info;
    info.name = printer.NameOf(object);
    info.wrapper = view.Get(server.wrapper).header.name;
    info.type = server.type;
    info.version = server.version;
    info.options = std::move(options);
    return TextOf(info);
  }
  duckdb::AttachInfo info;
  info.name = object.header.name;
  info.path = duckdb::ConstantExpression::String({});
  info.options.emplace("type", duckdb::ConstantExpression::String(
                                 std::string{SourceKindOf(object).name}));
  for (auto& option : options) {
    info.options.emplace(
      std::move(option.name),
      duckdb::ConstantExpression::String(std::move(option.value)));
  }
  return TextOf(info);
}

std::string SecretText(const Object& object) {
  const auto& secret = object.As<SecretDefinition>();
  const auto constant = [](std::string_view text) {
    return duckdb::ConstantExpression::String(std::string{text});
  };
  duckdb::CreateSecretInfo info;
  info.name = duckdb::QualifiedName{Identifier{object.header.name}};
  info.persistent = !IsSession(object.header.oid);
  info.type = constant(secret.type);
  if (!secret.provider.empty()) {
    info.provider = constant(secret.provider);
  }
  if (!secret.scope.empty()) {
    std::vector<duckdb::Value> scope{secret.scope.begin(), secret.scope.end()};
    info.scope = duckdb::ConstantExpression::FromValue(
      duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(scope)));
  }
  for (const auto& [name, value] : secret.options) {
    if (!absl::c_linear_search(secret.redacted, name)) {
      info.options.emplace(name, OptionValue(value));
    }
  }
  return TextOf(info);
}

std::string SubscriptionText(const Printer& printer, const Object& object) {
  const auto& subscription = object.As<SubscriptionDefinition>();
  duckdb::CreateSubscriptionInfo info;
  info.name = printer.NameOf(object);
  info.connection = irs::pg::WithoutSecrets(subscription.connection);
  info.publications = subscription.publications;
  auto& options = info.options;
  const SubscriptionDefinition standard;
  const auto add = [&](std::string_view name, auto value, auto otherwise) {
    if (value != otherwise) {
      options.emplace(name, duckdb::Value{magic_enum::enum_name(value)});
    }
  };
  options.emplace("connect", duckdb::Value::BOOLEAN(false));
  options.emplace("slot_name", duckdb::Value{subscription.slot});
  add("origin", subscription.origin, standard.origin);
  add("streaming", subscription.streaming, standard.streaming);
  add("synchronous_commit", subscription.synchronous_commit,
      standard.synchronous_commit);
  const auto add_flag = [&](std::string_view name, bool value, bool otherwise) {
    if (value != otherwise) {
      options.emplace(name, duckdb::Value::BOOLEAN(value));
    }
  };
  add_flag("binary", subscription.binary, standard.binary);
  add_flag("disable_on_error", subscription.disable_on_error,
           standard.disable_on_error);
  add_flag("password_required", subscription.password_required,
           standard.password_required);
  add_flag("run_as_owner", subscription.run_as_owner, standard.run_as_owner);
  add_flag("failover", subscription.failover, standard.failover);
  return TextOf(info);
}

std::string RoleText(const Object& object) {
  const auto& role = object.As<RoleDefinition>();
  duckdb::CreateRoleInfo info;
  info.name = duckdb::QualifiedName{Identifier{object.header.name}};
  info.attributes.set = role.options;
  info.attributes.clear = ~role.options;
  if (role.connection_limit != -1) {
    info.attributes.connection_limit = role.connection_limit;
  }
  info.attributes.valid_until = role.valid_until;
  return TextOf(info);
}

std::string TablespaceText(const Printer& printer, const Object& object) {
  duckdb::CreateTablespaceInfo info;
  info.name = duckdb::QualifiedName{Identifier{object.header.name}};
  info.location = object.As<TablespaceDefinition>().location;
  if (object.header.owner != 0) {
    info.owner = RoleOf(printer.View(), object.header.owner);
  }
  return TextOf(info);
}

std::string MembershipText(const CatalogView& view, const Object& object) {
  const auto& membership = object.As<MembershipDefinition>();
  duckdb::MembershipInfo info;
  info.roles = {RoleOf(view, membership.role)};
  info.members = {RoleOf(view, membership.member)};
  if (membership.grantor != 0) {
    info.granted_by = RoleOf(view, membership.grantor);
  }
  info.admin_option = membership.admin_option;
  info.inherit_option = membership.inherit_option;
  info.set_option = membership.set_option;
  return TextOf(info);
}

std::string SettingsText(const CatalogView& view, const Object& object) {
  const auto& setting = object.As<SettingDefinition>();
  duckdb::AlterSettingsInfo info;
  if (setting.role != 0) {
    info.role = RoleOf(view, setting.role);
  }
  if (setting.database != 0) {
    info.database = view.Get(setting.database).header.name;
  }
  return absl::StrJoin(setting.values, kEnd,
                       [&](std::string* out, const auto& value) {
                         info.changes = {{value.first, value.second}};
                         out->append(TextOf(info));
                       });
}

template<typename Info>
std::string GrantTexts(const CatalogView& view, const Object& object,
                       Kind objects, Info info) {
  const auto known = RightsOf(objects).privileges;
  std::string text;
  info.type = ObjectTypeOf(objects);
  const auto add = [&](const Grant& grant, AclMode rights, bool option) {
    if (rights == AclMode::NoRights) {
      return;
    }
    info.grant.rights = rights;
    info.grant.grantees = {RoleOf(view, grant.role)};
    info.grant.grant_option = option;
    absl::StrAppend(&text, text.empty() ? "" : kEnd, TextOf(info));
  };
  for (const auto& grant : object.header.grants) {
    add(grant, grant.rights & ~grant.options & known, false);
    add(grant, grant.options & known, true);
  }
  return text;
}

std::string DefaultPrivilegesText(const Printer& printer,
                                  const Object& object) {
  const auto& view = printer.View();
  const auto& privileges = object.As<DefaultPrivilegesDefinition>();
  duckdb::DefaultPrivilegesInfo info;
  info.roles = {RoleOf(view, privileges.role)};
  if (const auto& schema = view.Find(privileges.schema)) {
    info.schemas = {printer.NameOf(*schema)};
  }
  return GrantTexts(view, object, privileges.objects, std::move(info));
}

std::string WrapperGrantsText(const CatalogView& view, const Object& object) {
  const auto& wrapper = view.Get(object.As<WrapperGrantsDefinition>().wrapper);
  duckdb::GrantInfo info;
  info.objects.emplace_back(
    duckdb::QualifiedName{Identifier{wrapper.header.name}});
  return GrantTexts(view, object, Kind::Wrapper, std::move(info));
}

bool MayRepeatNames(const duckdb::QueryNode& query) {
  if (query.type != duckdb::QueryNodeType::SELECT_NODE ||
      !query.cte_map.map.empty()) {
    return true;
  }
  const auto& select = query.Cast<duckdb::SelectNode>();
  const auto& output = *select.select_list.front();
  if (select.select_list.size() != 1 ||
      output.GetExpressionType() != duckdb::ExpressionType::STAR ||
      !output.Cast<duckdb::StarExpression>().RenameList().empty()) {
    return true;
  }
  const auto& from = *select.from_table;
  return (from.type != duckdb::TableReferenceType::BASE_TABLE &&
          from.type != duckdb::TableReferenceType::TABLE_FUNCTION) ||
         !from.column_name_alias.empty();
}

}  // namespace

Options OptionsOf(const CatalogView& view, const ServerDefinition& server) {
  auto options = server.options;
  if (const auto& secret = view.Find(server.secret)) {
    options.emplace("secret", duckdb::Value{secret->header.name});
  }
  return options;
}

std::string_view WithoutParentheses(std::string_view text) {
  if (!text.starts_with('(')) {
    return text;
  }
  char quote = 0;
  size_t depth = 0;
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (quote != 0) {
      quote = c == quote ? 0 : quote;
    } else if (c == '\'' || c == '"') {
      quote = c;
    } else if (c == '(') {
      ++depth;
    } else if (c == ')' && --depth == 0) {
      return i + 1 == text.size() ? text.substr(1, i - 1) : text;
    }
  }
  return text;
}

std::string ScheduleText(const JobSchedule& schedule) {
  const auto interval = [](std::string_view keyword,
                           const duckdb::interval_t& value) {
    return value == duckdb::interval_t{0, 0, 0}
             ? std::string{}
             : absl::StrCat(keyword, " INTERVAL '",
                            duckdb::Interval::ToString(value), "'");
  };
  return absl::StrCat(magic_enum::enum_name(schedule.kind),
                      interval("", schedule.interval),
                      interval(" OFFSET", schedule.offset),
                      interval(" RANDOMIZE FOR", schedule.randomize),
                      schedule.concurrent ? " CONCURRENT" : "");
}

Printer::Printer(const Lookup& reader, bool pretty)
  : _view{reader.View()},
    _reader{&reader},
    _context{&reader.Context()},
    _home{reader.Scope().place},
    _pretty{pretty},
    _divides_integers{_context->GetParserOptions().integer_division} {}

duckdb::QualifiedName Printer::NameOf(const Object& object, Oid part) const {
  const auto& header = object.header;
  duckdb::QualifiedName name{Identifier{NameOfPart(object, part)}};
  const auto in_place = [&](Oid oid) {
    if (oid == 0 || oid == _home) {
      return;
    }
    if (const auto& place = _view.Find(oid)) {
      name.place = place->header.name;
      name.temporary = IsSession(oid);
    }
  };
  if (header.kind == Kind::Schema) {
    in_place(header.parent);
    return name;
  }
  const bool is_builtin = IsBuiltin(header.oid);
  const bool in_pg_catalog =
    is_builtin && !IsRelation(header.kind) &&
    header.parent == static_cast<Oid>(irs::pg::kPgCatalogSchema);
  const bool leads = _reader ? _reader->LeadsTo(object, part) : in_pg_catalog;
  const bool is_part = part != 0 && part != header.oid;
  if (header.kind == Kind::Trigger || leads || (in_pg_catalog && is_part)) {
    return name;
  }
  const auto& schema = _view.Find(_view.SchemaOf(object));
  if (!schema) {
    name.temporary = IsSession(header.oid);
    return name;
  }
  if (!is_builtin && schema->header.parent == 0) {
    name.temporary = schema->header.oid != _home;
    return name;
  }
  name.schema = schema->header.name;
  in_place(schema->header.parent);
  return name;
}

duckdb::QualifiedName Printer::NameOf(
  Oid place, const duckdb::SeenRelation& builtin) const {
  duckdb::QualifiedName name{builtin.schema, builtin.name};
  if (place != _home) {
    if (const auto& object = _view.Find(place)) {
      name.place = object->header.name;
      name.temporary = IsSession(place);
    }
  } else if (const auto* schema =
               Builtins::Get().Find(NameSet::Schemas, builtin.schema);
             schema && _reader &&
             _reader->LeadsTo(schema->header.oid, NameSet::Relations,
                              builtin.name)) {
    name.schema = {};
  }
  return name;
}

duckdb::QualifiedName Printer::SubjectOf(const Object& object) const {
  return _pretty ? NameOf(object) : Whole().NameOf(object);
}

bool Printer::CallsOnlyBuiltin(const Identifier& name,
                               const ArgumentNames& arguments) const {
  if (!_reader) {
    return true;
  }
  const duckdb::QualifiedName call{name};
  return absl::c_all_of(
    _reader->FindFunctions({.name = call}, arguments),
    [](const Object* found) { return IsBuiltin(found->header.oid); });
}

void Printer::WriteDivision(duckdb::FunctionExpression& call) const {
  if (!_divides_integers || !call.IsOperator() || !call.IsBuiltin()) {
    return;
  }
  if (call.FunctionName() == "/") {
    call.IsOperatorMutable() = false;
  } else if (_reader && call.FunctionName() == "//") {
    call.SetFunctionName(Identifier{"/"});
  }
}

void Printer::Shorten(std::vector<duckdb::OrderByNode>& orders) const {
  if (!_reader) {
    return;
  }
  const auto& context = _reader->Context();
  for (auto& order : orders) {
    const auto type = duckdb::RuntimeConfig::ResolveOrder(context, order.type);
    if (order.null_order ==
        duckdb::RuntimeConfig::ResolveNullOrder(
          context, type, duckdb::OrderByNullType::ORDER_DEFAULT)) {
      order.null_order = duckdb::OrderByNullType::ORDER_DEFAULT;
    }
    if (type == duckdb::RuntimeConfig::ResolveOrder(
                  context, duckdb::OrderType::ORDER_DEFAULT)) {
      order.type = duckdb::OrderType::ORDER_DEFAULT;
    }
  }
}

std::string Printer::Name(const Object& object) const {
  return NameOf(object).ToString();
}

std::string Printer::ArgumentTypes(const Object& function) const {
  return absl::StrJoin(ArgumentsOf(*this, function), ", ",
                       duckdb::ToStringFormatter{});
}

std::string Printer::Signature(const Object& function) const {
  duckdb::ObjectName name{NameOf(function)};
  name.arguments = ArgumentsOf(*this, function);
  return name.ToString();
}

std::string Printer::Type(const duckdb::LogicalType& type) const {
  return WithNames(*this, type).ToString();
}

std::string Printer::SqlType(const duckdb::LogicalType& type) const {
  return WithSqlNames(*this, type).ToString();
}

std::string Printer::Expression(
  const duckdb::ParsedExpression& expression) const {
  return WithCurrentNames(*this, expression)->ToString();
}

std::string Printer::Expression(const DomainCheck& check) const {
  return Parsed(*this, check).check->ToString();
}

std::string Printer::Query(const duckdb::QueryNode& query) const {
  return WithCurrentNames(*this, query)->ToString();
}

std::string Printer::Create(const Object& object, Script part) const {
  const auto with_late = [&](std::string text) {
    if (part == Script::Whole) {
      const auto late = LateConstraints(*this, object, part);
      absl::StrAppend(&text, late.empty() ? "" : kEnd, late);
    }
    return text;
  };
  switch (object.header.kind) {
    case Kind::Table:
      return with_late(TableText(*this, object, part));
    case Kind::Type:
      return with_late(TypeText(*this, object));
    case Kind::View:
      return ViewText(*this, object);
    case Kind::Sequence:
      return SequenceText(*this, object, part);
    case Kind::Function:
      return FunctionText(*this, object);
    case Kind::Dictionary:
      return DictionaryText(*this, object);
    case Kind::Index:
      return IndexText(*this, object);
    case Kind::Trigger:
      return part == Script::BeforeRows ? std::string{}
                                        : TriggerText(*this, object);
    case Kind::Job:
      return part == Script::BeforeRows ? std::string{}
                                        : JobText(*this, object);
    case Kind::Schema:
      return TextOf(Named<duckdb::CreateSchemaInfo>(*this, object));
    case Kind::Database:
      return DatabaseText(*this, object);
    case Kind::Server:
      return ServerText(*this, object);
    case Kind::Secret:
      return SecretText(object);
    case Kind::Subscription:
      return SubscriptionText(*this, object);
    case Kind::Tablespace:
      return TablespaceText(*this, object);
    case Kind::Role:
      return RoleText(object);
    case Kind::Membership:
      return MembershipText(_view, object);
    case Kind::Setting:
      return SettingsText(_view, object);
    case Kind::DefaultPrivileges:
      return DefaultPrivilegesText(*this, object);
    case Kind::WrapperGrants:
      return WrapperGrantsText(_view, object);
    case Kind::Origin:
      return absl::StrCat("SELECT pg_replication_origin_create(",
                          SQLString::ToString(object.header.name), ")");
    default:
      return {};
  }
}

std::string Printer::AfterRows(const Object& object) const {
  std::string text;
  const auto add = [&](std::string_view statement) {
    if (!statement.empty()) {
      absl::StrAppend(&text, statement, kEnd);
    }
  };
  add(LateConstraints(*this, object, Script::BeforeRows));
  if (object.header.kind == Kind::Trigger) {
    add(TriggerText(*this, object));
    add(FiringText(*this, object));
  } else if (object.header.kind == Kind::Sequence) {
    add(OwnerText(*this, object));
  } else if (const auto* job = object.If<JobDefinition>()) {
    const bool has_path = std::holds_alternative<std::string>(job->work);
    if (has_path) {
      const duckdb::SettingChange own{"search_path", job->search_path};
      add(own.ToString());
    }
    add(JobText(*this, object));
    if (has_path) {
      add("SET search_path TO ''");
    }
  }
  return text;
}

std::string Printer::Comments(const Object& object) const {
  const auto& header = object.header;
  duckdb::CommentInfo info;
  info.target = TargetOf(*this, object);
  std::string text;
  const auto add = [&](const duckdb::CommentInfo& comment) {
    absl::StrAppend(&text, comment.ToString(), "\n");
  };
  if (!header.comment.empty()) {
    if (header.kind == Kind::Trigger) {
      info.table = NameOf(_view.Get(header.parent));
    }
    info.comment = header.comment;
    add(info);
  }
  if (absl::c_all_of(header.parts,
                     [](const Part& part) { return part.comment.empty(); })) {
    return text;
  }
  const auto columns = CurrentColumnNames(_view, object);
  const auto* table = object.If<TableDefinition>();
  const auto* type = object.If<TypeDefinition>();
  for (const auto& part : header.parts) {
    if (part.comment.empty()) {
      continue;
    }
    auto on_part = info;
    on_part.comment = part.comment;
    if (const auto column = columns.find(part.oid); column != columns.end()) {
      on_part.column = column->second;
    } else if (table) {
      const auto it =
        absl::c_find_if(table->constraints, [&](const Constraint& constraint) {
          return constraint.oid == part.oid || constraint.index == part.oid;
        });
      if (it == table->constraints.end()) {
        continue;
      }
      if (it->oid == part.oid) {
        on_part.constraint = it->name;
      } else {
        on_part.target = {.type = ObjectType::Index};
        on_part.target.object.name = NameOf(object, part.oid);
      }
    } else if (type && type->domain) {
      const auto& domain = *type->domain;
      const auto it = absl::c_find_if(
        domain.checks,
        [&](const DomainCheck& check) { return check.oid == part.oid; });
      if (it != domain.checks.end()) {
        on_part.constraint = it->name;
      } else if (part.oid == domain.not_null_oid) {
        on_part.constraint = domain.not_null_name;
      } else {
        continue;
      }
    } else {
      continue;
    }
    add(on_part);
  }
  return text;
}

std::span<const ViewColumn> Printer::ColumnsOf(const Object& view) const {
  const auto& definition = view.As<ViewDefinition>();
  if (!definition.has_star) {
    return definition.columns;
  }
  if (_context) {
    return ViewColumns(*_context, view);
  }
  const auto* now = KnownColumns(_view, definition);
  return now ? *now->columns : definition.columns;
}

std::string Printer::ViewQuery(const Object& view) const {
  const auto& definition = view.As<ViewDefinition>();
  auto names = ListedNames(*this, view);
  if (!names.empty() && !definition.has_star) {
    if (const auto named = WithOutputNames(*this, *definition.query, names,
                                           definition.columns.size())) {
      return named->ToString();
    }
  }
  bool renames_star = false;
  const auto query = WithCurrentNames(*this, *definition.query, renames_star);
  if (names.empty() && definition.has_star &&
      (renames_star || MayRepeatNames(*query))) {
    const auto columns = ColumnsOf(view);
    const auto* now = KnownColumns(_view, definition);
    if (renames_star || (now && now->renamed)) {
      names = NamesOf(columns);
    }
  }
  if (names.empty()) {
    return query->ToString();
  }
  return absl::StrCat(
    "SELECT * FROM (", query->ToString(), ") AS ",
    SQLIdentifier::ToString(view.header.name), "(",
    absl::StrJoin(names, ", ", duckdb::SQLIdentifierFormatter{}), ")");
}

std::string Printer::ConstraintOf(const Object& table,
                                  const Constraint& constraint) const {
  return Parsed(*this, constraint, NamesIn(_view, table, constraint.columns))
    .ToString(ParsedConstraint::Place::Table);
}

std::string Printer::ConstraintDefinition(const Object& object,
                                          Oid constraint) const {
  using enum ParsedConstraint::Place;
  const auto of = [&](const auto& known) { return known.oid == constraint; };
  if (const auto* table = object.If<TableDefinition>()) {
    const auto it = absl::c_find_if(table->constraints, of);
    return it == table->constraints.end()
             ? std::string{}
             : Parsed(*this, *it, NamesIn(_view, object, it->columns))
                 .ToString(Alone);
  }
  const auto& domain = *object.As<TypeDefinition>().domain;
  if (constraint == domain.not_null_oid) {
    return ParsedConstraint{}.ToString(Alone);
  }
  const auto it = absl::c_find_if(domain.checks, of);
  return it == domain.checks.end() ? std::string{}
                                   : Parsed(*this, *it).ToString(Alone);
}

std::string Printer::KeyIndex(const Object& table,
                              const Constraint& key) const {
  duckdb::CreateIndexInfo info;
  info.name = duckdb::QualifiedName{Identifier{key.name}};
  info.relation = SubjectOf(table);
  info.method = kInvertedIndexTypeName;
  info.unique = true;
  for (auto& column : NamesIn(_view, table, key.columns)) {
    info.keys.push_back({
      .expression =
        std::make_shared<duckdb::ColumnRefExpression>(std::move(column)),
    });
  }
  return TextOf(info);
}

std::string Printer::IndexElement(const Object& index, size_t position) const {
  return AtPosition(
    index.As<IndexDefinition>(), position, [&](const auto& element) {
      return Parsed(*this, element, AttributeOf(*this, index, element))
        .ToString();
    });
}

std::string Printer::IndexAttribute(const Object& index,
                                    size_t position) const {
  auto text =
    AtPosition(index.As<IndexDefinition>(), position, [&](const auto& element) {
      return duckdb::ParsedIndexKey{
        .expression = AttributeOf(*this, index, element),
      }
        .ToString();
    });
  if (_pretty) {
    const auto inside = WithoutParentheses(text);
    if (WithoutParentheses(inside).size() != inside.size()) {
      return std::string{inside};
    }
  }
  return text;
}

std::string Printer::IndexAttributeName(const Object& index,
                                        size_t position) const {
  auto name =
    AtPosition(index.As<IndexDefinition>(), position, [&](const auto& element) {
      return AttributeOf(*this, index, element)->GetColumnName();
    });
  return name == duckdb::BaseExpression::ANONYMOUS_COLUMN_NAME
           ? std::string{"expr"}
           : name;
}

std::string Printer::Arguments(const Object& function, bool defaults) const {
  const auto& definition = function.As<FunctionDefinition>();
  return Signed(*this, definition, /*sql_names=*/true)
    .Arguments(definition.type, defaults ? " DEFAULT " : "");
}

std::string Printer::Result(const Object& function) const {
  return Signed(*this, function.As<FunctionDefinition>(), /*sql_names=*/true)
    .Returns();
}

}  // namespace sdb::catalog
