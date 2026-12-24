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

#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/type_visitor.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_data/attach_info.hpp>
#include <iresearch/parser/parsed_data/create_database_info.hpp>
#include <iresearch/parser/parsed_data/create_role_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_secret_info.hpp>
#include <iresearch/parser/parsed_data/create_sequence_info.hpp>
#include <iresearch/parser/parsed_data/create_server_info.hpp>
#include <iresearch/parser/parsed_data/create_subscription_info.hpp>
#include <iresearch/parser/parsed_data/create_tablespace_info.hpp>
#include <iresearch/parser/parsed_data/create_type_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/object_name.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/catalog/oids.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/current_names.h"
#include "catalog/names.h"
#include "catalog/references.h"
#include "catalog/role_option.h"
#include "catalog/search_path.h"
#include "catalog/secret.h"
#include "catalog/source.h"
#include "pg/catalog/oids.h"
#include "search/search_analyzer_impl.h"

namespace sdb::catalog {
namespace {

using duckdb::SQLIdentifier;
using duckdb::SQLString;

constexpr std::string_view kEnd = ";\n";

std::string Unended(std::string statement) {
  SDB_ASSERT(statement.ends_with(';'));
  statement.pop_back();
  return statement;
}

std::string Names(std::span<const std::string> names) {
  return absl::StrJoin(names, ", ", duckdb::SQLIdentifierFormatter{});
}

std::string ColumnNames(const CatalogView& view, const Object& relation,
                        std::span<const Oid> columns) {
  return absl::StrJoin(
    columns, ", ", [&](std::string* out, Oid column) {
      if (const auto* name = CurrentColumnName(view, relation, column)) {
        out->append(SQLIdentifier::ToString(*name));
      }
    });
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

duckdb::LogicalType TypeWithNames(const Printer& printer,
                                  const duckdb::LogicalType& type) {
  if (const auto oid = type.Oid(); oid != 0 && !IsBuiltin(oid)) {
    const auto& object = printer.View().Holding(oid);
    return object ? type.WithOid(oid, printer.NameOf(*object, oid).ToString(),
                                 type.ArrayOid())
                  : type;
  }
  if (type.IsNamed()) {
    return type;
  }
  return duckdb::TypeVisitor::ReplaceChildren(
    type, [&](const duckdb::LogicalType& child) {
      return TypeWithNames(printer, child);
    });
}

duckdb::ObjectType ObjectTypeOf(const Object& object) {
  switch (object.header.kind) {
    using enum duckdb::ObjectType;
    case Kind::View:
      return View;
    case Kind::Sequence:
      return Sequence;
    case Kind::Index:
      return Index;
    case Kind::Type:
      return object.As<TypeDefinition>().domain ? Domain : Type;
    case Kind::Function:
      switch (object.As<FunctionDefinition>().type) {
        using Type = FunctionDefinition::Type;
        case Type::Function:
          return Function;
        case Type::Procedure:
          return Procedure;
        case Type::ScalarMacro:
          return Macro;
        case Type::TableMacro:
          return TableMacro;
      }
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

std::string Head(const Printer& printer, const Object& object) {
  return absl::StrCat("CREATE ", magic_enum::enum_name(ObjectTypeOf(object)),
                      " ", printer.Name(object));
}

std::string With(const Options& options) {
  if (options.empty()) {
    return {};
  }
  return absl::StrCat(
    " WITH (",
    absl::StrJoin(options, ", ",
                  [](std::string* out, const auto& option) {
                    absl::StrAppend(out, SQLIdentifier::ToString(option.first));
                    if (!option.second.IsNull()) {
                      absl::StrAppend(out, " = ", option.second.ToSQLString());
                    }
                  }),
    ")");
}

std::string InTablespace(const CatalogView& view, Oid tablespace) {
  if (tablespace == 0 ||
      tablespace == static_cast<Oid>(pg::kPgDefaultTablespace)) {
    return {};
  }
  const auto& object = view.Find(tablespace);
  return object ? absl::StrCat(" TABLESPACE ",
                               SQLIdentifier::ToString(object->header.name))
                : std::string{};
}

std::string Codec(duckdb::CompressionType codec, uint32_t level) {
  if (codec == duckdb::CompressionType::COMPRESSION_AUTO) {
    return {};
  }
  auto text = absl::StrCat(" USING COMPRESSION ",
                           duckdb::CompressionTypeToString(codec));
  if (level != 0) {
    absl::StrAppend(&text, "(compression_level = ", level, ")");
  }
  return text;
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

std::string DomainCheckText(const Printer& printer, const DomainCheck& check,
                            std::string_view space) {
  auto expression = WithCurrentNames(printer, *check.expression);
  WriteValueAsKeyword(expression);
  return absl::StrCat("CHECK", space, "(", expression->ToString(), ")");
}

std::string ConstraintText(const Printer& printer, const Object& table,
                           const Constraint& constraint,
                           std::string_view space) {
  const auto& view = printer.View();
  const auto columns = [&] {
    return ColumnNames(view, table, constraint.columns);
  };
  const std::string_view timing = constraint.deferred ? " DEFERRED" : "";
  switch (constraint.type) {
    using enum Constraint::Type;
    case NotNull:
      return "NOT NULL";
    case Check:
      return absl::StrCat("CHECK", space, "(",
                          printer.Expression(*constraint.check), ")");
    case Unique:
      return absl::StrCat("UNIQUE", space, "(", columns(), ")", timing);
    case Primary:
      return absl::StrCat("PRIMARY KEY", space, "(", columns(), ")", timing);
    case Foreign: {
      const auto& referenced = view.Get(constraint.referenced_table);
      return absl::StrCat(
        "FOREIGN KEY (", columns(), ") REFERENCES ", printer.Name(referenced),
        "(", ColumnNames(view, referenced, constraint.referenced_columns), ")");
    }
  }
}

std::string ConstraintIn(const Printer& printer, const Object& object,
                         Oid constraint, bool alone) {
  const std::string_view space = alone ? " " : "";
  const auto finish = [&](std::string text, bool validated) {
    return absl::StrCat(text, alone && !validated ? " NOT VALID" : "");
  };
  const auto of = [&](const auto& known) { return known.oid == constraint; };
  if (const auto* table = object.If<TableDefinition>()) {
    const auto it = absl::c_find_if(table->constraints, of);
    if (it == table->constraints.end()) {
      return {};
    }
    auto text = ConstraintText(printer, object, *it, space);
    if (alone && it->type == Constraint::Type::NotNull) {
      absl::StrAppend(&text, " ",
                      ColumnNames(printer.View(), object, it->columns));
    }
    return finish(std::move(text), it->validated);
  }
  const auto& domain = object.As<TypeDefinition>().domain;
  SDB_ASSERT(domain);
  const auto it = absl::c_find_if(domain->checks, of);
  return it == domain->checks.end()
           ? std::string{}
           : finish(DomainCheckText(printer, *it, space), it->validated);
}

std::string WithName(std::string_view name, std::string_view text) {
  return absl::StrCat("CONSTRAINT ", SQLIdentifier::ToString(name), " ", text);
}

std::string ColumnText(const Printer& printer, const Column& column) {
  auto text = absl::StrCat(SQLIdentifier::ToString(column.name), " ",
                           printer.Type(column.type));
  if (column.type.id() == duckdb::LogicalTypeId::VARCHAR &&
      !column.type.IsNamed()) {
    if (const auto collation = duckdb::StringType::GetCollation(column.type);
        !collation.empty()) {
      absl::StrAppend(&text, " COLLATE ", SQLIdentifier::ToString(collation));
    }
  }
  if (column.IsGenerated()) {
    absl::StrAppend(
      &text, " GENERATED ALWAYS AS(", printer.Expression(*column.value), ")",
      column.content == Column::Content::Stored ? " STORED" : "");
  } else if (column.value) {
    absl::StrAppend(&text, " DEFAULT(", printer.Expression(*column.value), ")");
  }
  absl::StrAppend(&text, Codec(column.compression, column.compression_level));
  return text;
}

bool IsLate(const Constraint& constraint, Script part) noexcept {
  return !constraint.validated ||
         (part == Script::BeforeRows &&
          constraint.type == Constraint::Type::Foreign);
}

std::vector<std::string> LateConstraints(const Printer& printer,
                                         const Object& object, Script part) {
  std::vector<std::string> statements;
  if (const auto* table = object.If<TableDefinition>()) {
    for (const auto& constraint : table->constraints) {
      if (!IsLate(constraint, part)) {
        continue;
      }
      auto text = ConstraintIn(printer, object, constraint.oid, true);
      if (constraint.name !=
          DefaultConstraintName(object.header, *table, constraint)) {
        text = WithName(constraint.name, text);
      }
      statements.push_back(
        absl::StrCat("ALTER TABLE ", printer.Name(object), " ADD ", text));
    }
  } else if (const auto* type = object.If<TypeDefinition>();
             type && type->domain) {
    for (const auto& check : type->domain->checks) {
      if (!check.validated) {
        statements.push_back(absl::StrCat(
          "ALTER DOMAIN ", printer.Name(object), " ADD ",
          WithName(check.name,
                   ConstraintIn(printer, object, check.oid, true))));
      }
    }
  }
  return statements;
}

std::string TableText(const Printer& printer, const Object& object,
                      Script part) {
  using enum Constraint::Type;
  const auto& table = object.As<TableDefinition>();
  irs::containers::FlatHashMap<Oid, std::string> on_columns;
  std::vector<std::string> elements;
  std::vector<std::string> on_table;
  std::span<const Oid> primary;
  for (const auto& constraint : table.constraints) {
    if (constraint.type == Primary) {
      primary = constraint.columns;
    }
  }
  for (const auto type : {NotNull, Primary, Unique, Check, Foreign}) {
    for (const auto& constraint : table.constraints) {
      if (constraint.type != type || IsLate(constraint, part)) {
        continue;
      }
      const bool named = constraint.name != DefaultConstraintName(
                                              object.header, table, constraint);
      if (type == NotNull && !named &&
          absl::c_linear_search(primary, constraint.columns.front())) {
        continue;
      }
      const bool on_column =
        type == NotNull || (constraint.IsKey() && constraint.columns.size() == 1);
      auto text = [&] -> std::string {
        if (!on_column || type == NotNull) {
          return ConstraintText(printer, object, constraint, "");
        }
        return absl::StrCat(type == Primary ? "PRIMARY KEY" : "UNIQUE",
                            constraint.deferred ? " DEFERRED" : "");
      }();
      if (named) {
        text = WithName(constraint.name, text);
      }
      if (on_column) {
        absl::StrAppend(&on_columns[constraint.columns.front()], " ", text);
      } else {
        on_table.push_back(std::move(text));
      }
    }
  }
  elements.reserve(table.columns.size() + on_table.size());
  for (const auto& column : table.columns) {
    elements.push_back(
      absl::StrCat(ColumnText(printer, column), on_columns[column.oid]));
  }
  absl::c_move(on_table, std::back_inserter(elements));
  auto text = absl::StrCat(Head(printer, object), "(",
                           absl::StrJoin(elements, ", "), ")");
  if (!table.sort.empty()) {
    absl::StrAppend(
      &text, " SORTED BY (",
      absl::StrJoin(table.sort, ", ",
                    [&](std::string* out, const SortKey& key) {
                      absl::StrAppend(
                        out, printer.Expression(*key.expression),
                        key.order == duckdb::OrderType::DESCENDING ? " DESC "
                                                                   : " ASC ",
                        magic_enum::enum_name(key.nulls));
                    }),
      ")");
  }
  return absl::StrCat(text, With(table.options),
                      InTablespace(printer.View(), table.tablespace));
}

std::string ViewText(const Printer& printer, const Object& object) {
  const auto& view = object.As<ViewDefinition>();
  duckdb::CreateViewInfo info;
  info.name = printer.NameOf(object);
  info.columns.assign(view.names.begin(), view.names.end());
  info.query = WithCurrentNames(printer, *view.query);
  info.secure = view.secure;
  info.security_invoker = view.security_invoker;
  return Unended(info.ToString());
}

std::string SequenceText(const Printer& printer, const Object& object,
                         Script part) {
  const auto& sequence = object.As<SequenceDefinition>();
  duckdb::CreateSequenceInfo info;
  info.name = printer.NameOf(object);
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
          CurrentColumnName(printer.View(), *table, sequence.column)) {
      options.owned_by.emplace(printer.NameOf(*table),
                               duckdb::Identifier{*column});
    }
  }
  return Unended(info.ToString());
}

std::string TypeText(const Printer& printer, const Object& object) {
  const auto& type = object.As<TypeDefinition>();
  auto text = absl::StrCat(Head(printer, object), " AS ");
  if (!type.domain) {
    return absl::StrCat(text, printer.Type(type.type.WithoutName()));
  }
  absl::StrAppend(&text, printer.Type(type.type));
  const auto& domain = *type.domain;
  if (domain.default_value) {
    absl::StrAppend(&text, " DEFAULT ",
                    printer.Expression(*domain.default_value));
  }
  if (domain.not_null) {
    absl::StrAppend(&text, " NOT NULL");
  }
  for (const auto& check : domain.checks) {
    if (check.validated) {
      absl::StrAppend(
        &text, " ", WithName(check.name, DomainCheckText(printer, check, "")));
    }
  }
  return text;
}

std::string SettingText(std::string_view name, std::string_view value) {
  if (name != "search_path") {
    return absl::StrCat("SET ", SQLIdentifier::ToString(name), " TO ",
                        SQLString::ToString(value));
  }
  const auto path = ParseSearchPath(value);
  return absl::StrCat(
    "SET search_path TO ",
    path.entries.empty()
      ? "''"
      : absl::StrJoin(path.entries, ", ",
                      [](std::string* out, const PathEntry& entry) {
                        if (entry.place.empty()) {
                          out->append(SQLString::ToString(entry.schema));
                          return;
                        }
                        absl::StrAppend(out,
                                        SQLIdentifier::ToString(entry.place),
                                        ".",
                                        SQLIdentifier::ToString(entry.schema));
                      }));
}

std::string MacroText(const Printer& printer, const Object& object) {
  const auto& macro = object.As<FunctionDefinition>();
  auto text = absl::StrCat("CREATE MACRO ", printer.Name(object), " (");
  std::string_view separator;
  for (const auto& parameter : macro.parameters) {
    if (!parameter.IsInput()) {
      continue;
    }
    absl::StrAppend(&text, std::exchange(separator, ", "),
                    SQLIdentifier::ToString(parameter.name));
    if (parameter.type) {
      absl::StrAppend(&text, " ", printer.Type(*parameter.type));
    }
    if (parameter.default_value) {
      absl::StrAppend(&text,
                      " := ", printer.Expression(*parameter.default_value));
    }
  }
  absl::StrAppend(&text, ") AS ");
  if (const auto* expression = std::get_if<StoredExpression>(&macro.body)) {
    return absl::StrCat(text, "(", printer.Expression(**expression), ")");
  }
  const auto& queries = std::get<std::vector<StoredQuery>>(macro.body);
  return absl::StrCat(text, "TABLE (", printer.Query(*queries.front()), ")");
}

std::string FunctionText(const Printer& printer, const Object& object) {
  using Type = FunctionDefinition::Type;
  const auto& function = object.As<FunctionDefinition>();
  if (function.type == Type::ScalarMacro || function.type == Type::TableMacro) {
    return MacroText(printer, object);
  }
  auto text = absl::StrCat(Head(printer, object), "(",
                           printer.Arguments(object, true), ")\n");
  if (const auto result = printer.Result(object); !result.empty()) {
    absl::StrAppend(&text, " RETURNS ", result, "\n");
  }
  absl::StrAppend(&text, " LANGUAGE sql\n");
  const auto options = absl::StrCat(
    function.volatility == FunctionDefinition::Volatility::Volatile
      ? ""
      : absl::StrCat(" ", absl::AsciiStrToUpper(
                            magic_enum::enum_name(function.volatility))),
    function.strict ? " STRICT" : "",
    function.security_definer ? " SECURITY DEFINER" : "");
  if (!options.empty()) {
    absl::StrAppend(&text, options, "\n");
  }
  if (function.search_path) {
    absl::StrAppend(&text, " ", SettingText("search_path", *function.search_path),
                    "\n");
  }
  std::visit(
    absl::Overload{
      [&](const std::string& body) {
        std::string tag =
          function.type == Type::Procedure ? "$procedure" : "$function";
        while (body.contains(tag)) {
          tag.push_back('x');
        }
        absl::StrAppend(&text, "AS ", tag, "$", body, tag, "$");
      },
      [&](const StoredExpression& body) {
        absl::StrAppend(&text, "RETURN ", printer.Expression(*body));
      },
      [&](const std::vector<StoredQuery>& body) {
        absl::StrAppend(&text, "BEGIN ATOMIC\n");
        for (const auto& query : body) {
          absl::StrAppend(&text, " ", printer.Query(*query), kEnd);
        }
        absl::StrAppend(&text, "END");
      },
    },
    function.body);
  return text;
}

std::string DictionaryText(const Printer& printer, const Object& object) {
  const auto& dictionary = object.As<DictionaryDefinition>();
  const auto features =
    search::Features{static_cast<irs::IndexFeatures>(dictionary.features)}
      .Names();
  return absl::StrCat(Head(printer, object), " AS ",
                      printer.Expression(*dictionary.stages),
                      features.empty() ? "" : " WITH (", features,
                      features.empty() ? "" : ")");
}

std::string AttributeText(const Printer& printer, const Object& index,
                          Oid column, const StoredExpression& expression) {
  if (!expression) {
    const auto& view = printer.View();
    const auto* name =
      CurrentColumnName(view, view.Get(index.header.parent), column);
    return name ? SQLIdentifier::ToString(*name) : std::string{};
  }
  auto tree = WithCurrentNames(printer, *expression, &index);
  const bool like_function =
    tree->GetExpressionType() == duckdb::ExpressionType::OPERATOR_COALESCE ||
    (tree->GetExpressionClass() == duckdb::ExpressionClass::FUNCTION &&
     !tree->Cast<duckdb::FunctionExpression>().IsOperator());
  return like_function ? tree->ToString()
                       : absl::StrCat("(", tree->ToString(), ")");
}

std::string OptionList(const Options& options) {
  return absl::StrCat(
    " (",
    absl::StrJoin(options, ", ",
                  [](std::string* out, const auto& option) {
                    absl::StrAppend(out, SQLIdentifier::ToString(option.first),
                                    " = ", option.second.ToSQLString());
                  }),
    ")");
}

std::string KeyText(const Printer& printer, const Object& index,
                    const IndexKey& key) {
  auto text = AttributeText(printer, index, key.column, key.expression);
  if (const auto& dictionary = printer.View().Find(key.dictionary)) {
    absl::StrAppend(&text, " ", printer.Name(*dictionary));
  } else if (!key.method.empty()) {
    absl::StrAppend(&text, " ", key.method);
  }
  if (!key.options.empty()) {
    absl::StrAppend(&text, OptionList(key.options));
  }
  const bool descending = key.order == duckdb::OrderType::DESCENDING;
  const bool nulls_first = key.nulls == duckdb::OrderByNullType::NULLS_FIRST;
  if (descending) {
    absl::StrAppend(&text, " DESC");
  }
  if (descending != nulls_first) {
    absl::StrAppend(&text, " ", magic_enum::enum_name(key.nulls));
  }
  return text;
}

Options OptionsOf(const IncludedColumn& column) {
  Options options;
  if (column.compression != duckdb::CompressionType::COMPRESSION_AUTO) {
    options.emplace("compression", std::string{duckdb::CompressionTypeToString(
                                     column.compression)});
  }
  if (column.compression_level != 0) {
    options.emplace("compression_level",
                    duckdb::Value::UTINYINT(column.compression_level));
  }
  if (column.distinct != irs::DistinctStats::None) {
    options.emplace("distinct", absl::AsciiStrToLower(
                                  magic_enum::enum_name(column.distinct)));
  }
  return options;
}

std::string IncludedText(const Printer& printer, const Object& index,
                         const IncludedColumn& column) {
  auto text = AttributeText(printer, index, column.column, column.expression);
  const auto options = OptionsOf(column);
  if (column.expression || !options.empty()) {
    absl::StrAppend(&text, " ", kIncludedKeyMethod, OptionList(options));
  }
  return text;
}

std::string IndexText(const Printer& printer, const Object& object) {
  const auto& index = object.As<IndexDefinition>();
  const auto& view = printer.View();
  std::vector<std::string> listed;
  std::vector<std::string> included;
  listed.reserve(index.keys.size());
  for (const auto& key : index.keys) {
    listed.push_back(KeyText(printer, object, key));
  }
  for (const auto& column : index.included) {
    (column.expression ? listed : included)
      .push_back(IncludedText(printer, object, column));
  }
  auto text = absl::StrCat("CREATE ", index.unique ? "UNIQUE " : "", "INDEX ",
                           SQLIdentifier::ToString(object.header.name), " ON ",
                           printer.Name(view.Get(object.header.parent)));
  if (!index.method.empty()) {
    absl::StrAppend(&text, " USING ", SQLIdentifier::ToString(index.method));
  }
  if (!listed.empty()) {
    absl::StrAppend(&text, " (", absl::StrJoin(listed, ", "), ")");
  }
  if (!included.empty()) {
    absl::StrAppend(&text, " INCLUDE (", absl::StrJoin(included, ", "), ")");
  }
  absl::StrAppend(&text, With(index.options),
                  InTablespace(view, index.tablespace));
  if (index.predicate) {
    absl::StrAppend(
      &text, " WHERE ",
      WithCurrentNames(printer, *index.predicate, &object)->ToString());
  }
  return text;
}

std::string TriggerText(const Printer& printer, const Object& object) {
  const auto& trigger = object.As<TriggerDefinition>();
  const auto& view = printer.View();
  auto text = absl::StrCat(
    Head(printer, object), " ", magic_enum::enum_name(trigger.timing), " ",
    absl::StrJoin(trigger.events, " OR ",
                  [](std::string* out, duckdb::TriggerEventType event) {
                    out->append(magic_enum::enum_name(event));
                  }));
  const auto& table = view.Get(object.header.parent);
  if (!trigger.columns.empty()) {
    absl::StrAppend(&text, " OF ", ColumnNames(view, table, trigger.columns));
  }
  absl::StrAppend(&text, " ON ", printer.Name(table));
  if (!trigger.old_table.empty() || !trigger.new_table.empty()) {
    absl::StrAppend(&text, " REFERENCING");
  }
  if (!trigger.old_table.empty()) {
    absl::StrAppend(&text, " OLD TABLE AS ",
                    SQLIdentifier::ToString(trigger.old_table));
  }
  if (!trigger.new_table.empty()) {
    absl::StrAppend(&text, " NEW TABLE AS ",
                    SQLIdentifier::ToString(trigger.new_table));
  }
  return absl::StrCat(
    text, " FOR EACH ", magic_enum::enum_name(trigger.for_each), " ",
    WithCurrentNames(printer, *trigger.body, &object)->ToString());
}

std::string FiringText(const Printer& printer, const Object& object) {
  const std::string_view mode = [&] -> std::string_view {
    switch (object.As<TriggerDefinition>().firing) {
      using enum duckdb::TriggerFiring;
      case ORIGIN:
        return {};
      case DISABLED:
        return "DISABLE";
      case REPLICA:
        return "ENABLE REPLICA";
      case ALWAYS:
        return "ENABLE ALWAYS";
    }
  }();
  return mode.empty()
           ? std::string{}
           : absl::StrCat("ALTER TABLE ",
                          printer.Name(printer.View().Get(object.header.parent)),
                          " ", mode, " TRIGGER ",
                          SQLIdentifier::ToString(object.header.name));
}

std::string JobText(const Printer& printer, const Object& object) {
  const auto& job = object.As<JobDefinition>();
  const auto name = printer.Name(object);
  if (const auto* script = std::get_if<std::string>(&job.work)) {
    return absl::StrCat("CREATE JOB ", name, " ", ScheduleText(job.schedule),
                        job.suspended ? " SUSPENDED" : "", " AS ",
                        SQLString::ToString(*script));
  }
  auto text = absl::StrCat("ALTER JOB ", name, " SET SCHEDULE ",
                           ScheduleText(job.schedule));
  if (job.suspended) {
    absl::StrAppend(&text, kEnd, "ALTER JOB ", name, " SUSPEND");
  }
  const auto& index = printer.View().Get(std::get<Oid>(job.work));
  if (index.header.name == object.header.name) {
    return text;
  }
  return absl::StrCat("ALTER JOB ", printer.Name(index), " RENAME TO ",
                      SQLIdentifier::ToString(object.header.name), kEnd, text);
}

std::string DatabaseText(const Printer& printer, const Object& object) {
  const auto& database = object.As<DatabaseDefinition>();
  duckdb::CreateDatabaseInfo info;
  info.name = printer.NameOf(object);
  if (database.connection_limit != -1) {
    info.limits.connection_limit = database.connection_limit;
  }
  if (!database.allow_connections) {
    info.limits.allow_connections = false;
  }
  info.options = database.options;
  if (const auto& tablespace = printer.View().Find(database.tablespace);
      tablespace && !IsBuiltin(tablespace->header.oid)) {
    info.tablespace = tablespace->header.name;
  }
  return Unended(info.ToString());
}

std::string ServerText(const Printer& printer, const Object& object) {
  const auto& server = object.As<ServerDefinition>();
  const auto& view = printer.View();
  std::vector<duckdb::ServerOption> options;
  options.reserve(server.options.size() + 1);
  for (const auto& [name, value] : server.options) {
    if (!IsPassword(server, name)) {
      options.emplace_back(name, value.ToString());
    }
  }
  if (const auto& secret = view.Find(server.secret)) {
    options.emplace_back("secret", secret->header.name);
  }
  if (!IsSession(object.header.oid)) {
    duckdb::CreateServerInfo info;
    info.name = printer.NameOf(object);
    info.wrapper = view.Get(server.wrapper).header.name;
    info.type = server.type;
    info.version = server.version;
    info.options = std::move(options);
    return Unended(info.ToString());
  }
  duckdb::AttachInfo info;
  info.name = object.header.name;
  info.path = duckdb::ConstantExpression::String({});
  info.options.emplace("type", duckdb::ConstantExpression::String(std::string{
                                 SourceKindOf(object).name}));
  for (auto& option : options) {
    info.options.emplace(
      std::move(option.name),
      duckdb::ConstantExpression::String(std::move(option.value)));
  }
  return Unended(info.ToString());
}

std::string SecretText(const Printer& printer, const Object& object) {
  const auto& secret = object.As<SecretDefinition>();
  const auto constant = [](std::string_view text) {
    return duckdb::ConstantExpression::String(std::string{text});
  };
  duckdb::CreateSecretInfo info;
  info.name = duckdb::Identifier{object.header.name};
  info.persistent = !IsSession(object.header.oid);
  info.type = constant(secret.type);
  if (!secret.provider.empty()) {
    info.provider = constant(secret.provider);
  }
  if (!secret.scope.empty()) {
    std::vector<duckdb::Value> scope{secret.scope.begin(), secret.scope.end()};
    info.scope = duckdb::ConstantExpression::FromValue(duckdb::Value::LIST(
      duckdb::LogicalType::VARCHAR, std::move(scope)));
  }
  for (const auto& [name, value] : secret.options) {
    if (!absl::c_linear_search(secret.redacted, name)) {
      info.options.emplace(name, duckdb::ConstantExpression::FromValue(value));
    }
  }
  return Unended(info.ToString());
}

std::string SubscriptionText(const Printer& printer, const Object& object) {
  const auto& subscription = object.As<SubscriptionDefinition>();
  duckdb::CreateSubscriptionInfo info;
  info.name = printer.NameOf(object);
  info.connection = subscription.connection;
  info.publications = subscription.publications;
  auto& options = info.options;
  const SubscriptionDefinition standard;
  const auto add = [&](std::string_view name, const auto& value,
                       const auto& otherwise) {
    if (value != otherwise) {
      options.emplace(name, duckdb::Value{value});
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
  return Unended(info.ToString());
}

std::string RoleText(const Object& object) {
  const auto& role = object.As<RoleDefinition>();
  duckdb::CreateRoleInfo info;
  info.name = duckdb::Identifier{object.header.name};
  info.attributes.set = role.options;
  info.attributes.clear = ~role.options;
  if (role.connection_limit != -1) {
    info.attributes.connection_limit = role.connection_limit;
  }
  info.attributes.valid_until = role.valid_until;
  return Unended(info.ToString());
}

std::string TablespaceText(const Printer& printer, const Object& object) {
  duckdb::CreateTablespaceInfo info;
  info.name = duckdb::Identifier{object.header.name};
  info.location = object.As<TablespaceDefinition>().location;
  if (const auto& owner = printer.View().Find(object.header.owner)) {
    info.owner = duckdb::RoleSpec{duckdb::Identifier{owner->header.name}};
  }
  return Unended(info.ToString());
}

std::string RoleName(const CatalogView& view, Oid role) {
  const auto& object = view.Find(role);
  return object ? SQLIdentifier::ToString(object->header.name)
                : std::string{"PUBLIC"};
}

std::string MembershipText(const CatalogView& view, const Object& object) {
  const auto& membership = object.As<MembershipDefinition>();
  auto text =
    absl::StrCat("GRANT ", RoleName(view, membership.role), " TO ",
                 RoleName(view, membership.member), " WITH ADMIN ",
                 membership.admin_option ? "TRUE" : "FALSE", ", INHERIT ",
                 membership.inherit_option ? "TRUE" : "FALSE", ", SET ",
                 membership.set_option ? "TRUE" : "FALSE");
  if (membership.grantor != 0) {
    absl::StrAppend(&text, " GRANTED BY ", RoleName(view, membership.grantor));
  }
  return text;
}

std::string SettingsText(const CatalogView& view, const Object& object) {
  const auto& setting = object.As<SettingDefinition>();
  const auto database = [&] {
    return SQLIdentifier::ToString(view.Get(setting.database).header.name);
  };
  const auto of =
    setting.role == 0
      ? absl::StrCat("ALTER DATABASE ", database(), " ")
      : absl::StrCat("ALTER ROLE ", RoleName(view, setting.role), " ",
                     setting.database == 0 ? "" : "IN DATABASE ",
                     setting.database == 0 ? std::string{} : database(),
                     setting.database == 0 ? "" : " ");
  return absl::StrJoin(setting.values, kEnd,
                       [&](std::string* out, const auto& value) {
                         absl::StrAppend(
                           out, of, SettingText(value.first, value.second));
                       });
}

std::string GrantTexts(const CatalogView& view, const Object& object,
                       std::string_view front, std::string_view on,
                       Kind objects) {
  const auto known = RightsOf(objects).privileges;
  std::vector<std::string> statements;
  const auto add = [&](const Grant& grant, AclMode rights, bool option) {
    if (rights == AclMode::NoRights) {
      return;
    }
    std::vector<std::string_view> names;
    for (const auto& privilege : kAclPrivileges) {
      if ((rights & privilege.mode) != AclMode::NoRights) {
        names.push_back(privilege.keyword);
      }
    }
    statements.push_back(absl::StrCat(
      front, "GRANT ", absl::StrJoin(names, ", "), " ON ", on, " TO ",
      RoleName(view, grant.role), option ? " WITH GRANT OPTION" : ""));
  };
  for (const auto& grant : object.header.grants) {
    add(grant, grant.rights & ~grant.options & known, false);
    add(grant, grant.options & known, true);
  }
  return absl::StrJoin(statements, kEnd);
}

std::string DefaultPrivilegesText(const Printer& printer,
                                  const Object& object) {
  const auto& view = printer.View();
  const auto& privileges = object.As<DefaultPrivilegesDefinition>();
  auto front = absl::StrCat("ALTER DEFAULT PRIVILEGES FOR ROLE ",
                            RoleName(view, privileges.role), " ");
  if (const auto& schema = view.Find(privileges.schema)) {
    absl::StrAppend(&front, "IN SCHEMA ", printer.Name(*schema), " ");
  }
  const auto objects = absl::StrCat(
    absl::AsciiStrToUpper(RightsOf(privileges.objects).noun), "S");
  return GrantTexts(view, object, front, objects, privileges.objects);
}

std::string CommentOn(std::string_view what, std::string_view name,
                      std::string_view comment) {
  return comment.empty()
           ? std::string{}
           : absl::StrCat("COMMENT ON ", what, " ", name, " IS ",
                          SQLString::ToString(comment), kEnd);
}

duckdb::SelectNode& FirstSelect(duckdb::QueryNode& query, bool& by_name) {
  auto* node = &query;
  while (node->type == duckdb::QueryNodeType::SET_OPERATION_NODE) {
    auto& set = node->Cast<duckdb::SetOperationNode>();
    by_name |= set.setop_type == duckdb::SetOperationType::UNION_BY_NAME;
    node = set.children.front().get();
  }
  return node->Cast<duckdb::SelectNode>();
}

std::string TypeName(const Printer& printer, const Parameter& parameter) {
  return printer.SqlType(
    parameter.type.value_or(duckdb::LogicalType::UNKNOWN));
}

}  // namespace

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

duckdb::QualifiedName Printer::NameOf(const Object& object, Oid part) const {
  const auto& header = object.header;
  duckdb::QualifiedName name{duckdb::Identifier{NameOfPart(object, part)}};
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
  if (header.kind == Kind::Trigger) {
    return name;
  }
  const auto& schema = _view.Find(_view.SchemaOf(object));
  if (!schema) {
    name.temporary = IsSession(header.oid);
    return name;
  }
  if (IsBuiltin(header.oid)) {
    if (IsRelation(header.kind)) {
      name.schema = schema->header.name;
    }
    return name;
  }
  if (schema->header.parent == 0) {
    name.temporary = schema->header.oid != _home;
    return name;
  }
  name.schema = schema->header.name;
  in_place(schema->header.parent);
  return name;
}

std::string Printer::Name(const Object& object) const {
  return NameOf(object).ToString();
}

std::string Printer::ArgumentTypes(const Object& function) const {
  std::string types;
  if (const auto* definition = function.If<FunctionDefinition>()) {
    for (const auto& parameter : definition->parameters) {
      if (parameter.IsInput()) {
        absl::StrAppend(&types, types.empty() ? "" : ", ",
                        TypeName(*this, parameter));
      }
    }
  }
  return types;
}

std::string Printer::Signature(const Object& function) const {
  return absl::StrCat(Name(function), "(", ArgumentTypes(function), ")");
}

std::string Printer::Type(const duckdb::LogicalType& type) const {
  return TypeWithNames(*this, type).ToString();
}

std::string Printer::SqlType(const duckdb::LogicalType& type) const {
  if (type.id() == duckdb::LogicalTypeId::LIST && !type.IsNamed() &&
      type.HasParameters()) {
    return absl::StrCat(SqlType(duckdb::ListType::GetChildType(type)), "[]");
  }
  const auto* builtin =
    IsBuiltin(type.Oid())
      ? irs::pg::FindBaseType(irs::pg::CatalogTypeOid(type))
      : nullptr;
  if (!builtin || builtin->oid >= static_cast<int64_t>(irs::pg::kMinSystem) ||
      irs::pg::BuiltinLogicalType(*builtin) != type) {
    return Type(type);
  }
  const auto name = irs::pg::SqlTypeName(builtin->oid);
  return std::string{name.empty() ? builtin->name : name};
}

std::string Printer::Expression(
  const duckdb::ParsedExpression& expression) const {
  return WithCurrentNames(*this, expression)->ToString();
}

std::string Printer::Query(const duckdb::QueryNode& query) const {
  return WithCurrentNames(*this, query)->ToString();
}

std::string Printer::Create(const Object& object, Script part) const {
  const auto with_late = [&](std::string text) {
    if (part == Script::Whole) {
      for (const auto& statement : LateConstraints(*this, object, part)) {
        absl::StrAppend(&text, kEnd, statement);
      }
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
      return Head(*this, object);
    case Kind::Database:
      return DatabaseText(*this, object);
    case Kind::Server:
      return ServerText(*this, object);
    case Kind::Secret:
      return SecretText(*this, object);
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
    case Kind::WrapperGrants: {
      const auto& wrapper =
        _view.Get(object.As<WrapperGrantsDefinition>().wrapper);
      return GrantTexts(
        _view, object, "",
        absl::StrCat("FOREIGN DATA WRAPPER ",
                     SQLIdentifier::ToString(wrapper.header.name)),
        Kind::Wrapper);
    }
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
  for (const auto& statement :
       LateConstraints(*this, object, Script::BeforeRows)) {
    add(statement);
  }
  if (object.header.kind == Kind::Trigger) {
    add(TriggerText(*this, object));
    add(FiringText(*this, object));
  } else if (const auto* job = object.If<JobDefinition>()) {
    const bool has_path = std::holds_alternative<std::string>(job->work);
    if (has_path) {
      add(SettingText("search_path", job->search_path));
    }
    add(JobText(*this, object));
    if (has_path) {
      add(SettingText("search_path", {}));
    }
  } else if (const auto* sequence = object.If<SequenceDefinition>()) {
    if (const auto& table = _view.Find(sequence->table)) {
      add(absl::StrCat("ALTER SEQUENCE ", Name(object), " OWNED BY ",
                       Name(*table), ".",
                       ColumnNames(_view, *table, {&sequence->column, 1})));
    }
  }
  return text;
}

std::string Printer::Comments(const Object& object) const {
  const auto& header = object.header;
  const auto name = Name(object);
  const auto type = ObjectTypeOf(object);
  const auto on = [&] -> std::string {
    if (type == duckdb::ObjectType::Function ||
        type == duckdb::ObjectType::Procedure) {
      return Signature(object);
    }
    if (type == duckdb::ObjectType::Trigger) {
      return absl::StrCat(name, " ON ", Name(_view.Get(header.parent)));
    }
    return name;
  }();
  auto text = CommentOn(magic_enum::enum_name(type), on, header.comment);
  for (const auto& part : header.parts) {
    if (part.comment.empty()) {
      continue;
    }
    if (const auto* column = CurrentColumnName(_view, object, part.oid)) {
      absl::StrAppend(
        &text,
        CommentOn("COLUMN",
                  absl::StrCat(name, ".", SQLIdentifier::ToString(*column)),
                  part.comment));
      continue;
    }
    const auto constraint_on = [&](std::string_view constraint,
                                   std::string_view kind) {
      absl::StrAppend(&text, CommentOn("CONSTRAINT",
                                       absl::StrCat(SQLIdentifier::ToString(
                                                      constraint),
                                                    " ON ", kind, name),
                                       part.comment));
    };
    if (const auto* table = object.If<TableDefinition>()) {
      for (const auto& constraint : table->constraints) {
        if (constraint.oid == part.oid) {
          constraint_on(constraint.name, "");
        } else if (constraint.index == part.oid) {
          absl::StrAppend(&text,
                          CommentOn("INDEX", NameOf(object, part.oid).ToString(),
                                    part.comment));
        }
      }
    } else if (const auto* definition = object.If<TypeDefinition>();
               definition && definition->domain) {
      for (const auto& check : definition->domain->checks) {
        if (check.oid == part.oid) {
          constraint_on(check.name, "DOMAIN ");
        }
      }
    }
  }
  return text;
}

std::string Printer::ViewQuery(const Object& view) const {
  const auto& definition = view.As<ViewDefinition>();
  auto query = WithCurrentNames(*this, *definition.query);
  const auto& names = definition.names;
  if (names.empty()) {
    return query->ToString();
  }
  bool by_name = false;
  auto& outputs = FirstSelect(*query, by_name).select_list;
  if (by_name || definition.has_star ||
      outputs.size() != definition.columns.size()) {
    return absl::StrCat("SELECT * FROM (", query->ToString(), ") AS ",
                        SQLIdentifier::ToString(view.header.name), "(",
                        Names(names), ")");
  }
  for (size_t i = 0; i != names.size(); ++i) {
    if (outputs[i]->GetColumnName() != names[i]) {
      outputs[i]->SetAlias(duckdb::Identifier{names[i]});
    }
  }
  return query->ToString();
}

std::string Printer::ConstraintOf(const Object& object, Oid constraint) const {
  return ConstraintIn(*this, object, constraint, false);
}

std::string Printer::ConstraintDefinition(const Object& object,
                                          Oid constraint) const {
  return ConstraintIn(*this, object, constraint, true);
}

std::string Printer::KeyIndex(const Object& table,
                              const Constraint& key) const {
  return absl::StrCat("CREATE UNIQUE INDEX ", SQLIdentifier::ToString(key.name),
                      " ON ", Name(table), " USING ", kInvertedIndexTypeName,
                      " (",
                      ColumnNames(_view, table, key.columns), ")");
}

std::string Printer::IndexElement(const Object& index, size_t position) const {
  const auto& definition = index.As<IndexDefinition>();
  const auto keys = definition.keys.size();
  if (position < keys) {
    return KeyText(*this, index, definition.keys[position]);
  }
  return position - keys < definition.included.size()
           ? IncludedText(*this, index, definition.included[position - keys])
           : std::string{};
}

std::string Printer::IndexAttribute(const Object& index,
                                    size_t position) const {
  const auto& definition = index.As<IndexDefinition>();
  const auto keys = definition.keys.size();
  const auto of = [&](const auto& element) {
    return AttributeText(*this, index, element.column, element.expression);
  };
  if (position < keys) {
    return of(definition.keys[position]);
  }
  return position - keys < definition.included.size()
           ? of(definition.included[position - keys])
           : std::string{};
}

std::string Printer::Arguments(const Object& function, bool defaults) const {
  const auto& definition = function.As<FunctionDefinition>();
  const bool is_procedure =
    definition.type == FunctionDefinition::Type::Procedure;
  std::vector<std::string> arguments;
  arguments.reserve(definition.parameters.size());
  for (const auto& parameter : definition.parameters) {
    std::vector<std::string> parts;
    switch (parameter.mode) {
      using enum Parameter::Mode;
      case Table:
        continue;
      case In:
        if (is_procedure) {
          parts.emplace_back("IN");
        }
        break;
      default:
        parts.push_back(
          absl::AsciiStrToUpper(magic_enum::enum_name(parameter.mode)));
    }
    if (!parameter.name.empty()) {
      parts.push_back(SQLIdentifier::ToString(parameter.name));
    }
    if (parameter.type) {
      parts.push_back(SqlType(*parameter.type));
    }
    if (defaults && parameter.default_value) {
      parts.push_back(
        absl::StrCat("DEFAULT ", Expression(*parameter.default_value)));
    }
    arguments.push_back(absl::StrJoin(parts, " "));
  }
  return absl::StrJoin(arguments, ", ");
}

std::string Printer::Result(const Object& function) const {
  const auto& definition = function.As<FunctionDefinition>();
  const auto& result = definition.result;
  if (definition.type == FunctionDefinition::Type::Procedure ||
      result.empty()) {
    return {};
  }
  const bool has_outputs =
    absl::c_any_of(definition.parameters, [](const Parameter& parameter) {
      return parameter.mode == Parameter::Mode::Out ||
             parameter.mode == Parameter::Mode::InOut;
    });
  if (definition.returns_set && !has_outputs && !result.front().name.empty()) {
    return absl::StrCat(
      "TABLE(",
      absl::StrJoin(result, ", ",
                    [&](std::string* out, const ResultColumn& column) {
                      absl::StrAppend(out, SQLIdentifier::ToString(column.name),
                                      " ", SqlType(column.type));
                    }),
      ")");
  }
  return absl::StrCat(definition.returns_set ? "SETOF " : "",
                      result.size() > 1 ? "record"
                                        : SqlType(result.front().type));
}

}  // namespace sdb::catalog
