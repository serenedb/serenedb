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

#include "server/planner/binder/statement/table_builder.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstdint>
#include <ranges>
#include <string_view>
#include <utility>
#include <variant>

#include "iresearch/types/cast/rules.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/create.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/sequence.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/catalog/system/equality.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::CatalogView;
using sdb::catalog::Column;
using sdb::catalog::ColumnNamed;
using sdb::catalog::ColumnOf;
using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::LocalRelation;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::TableDefinition;

namespace {

constexpr std::string_view kDependsOnItself =
  "This would cause the generated column to depend on its own value.";

std::shared_ptr<Binder> BinderOfColumns(Binder& caller, const CatalogView& view,
                                        const Object& table) {
  const auto& columns = table.As<TableDefinition>().columns;
  ColumnNames names;
  std::vector<LogicalType> types;
  names.bound.reserve(columns.size());
  types.reserve(columns.size());
  for (const auto& column : columns) {
    names.bound.emplace_back(column.name);
    types.push_back(column.type);
  }
  const LocalRelation relation{
    .version = &view.VersionOf(table.header.oid),
    .object = &table,
  };
  auto binder = Binder::CreateBinder(caller.context, caller);
  binder->bind_context.AddBinding(std::make_unique<Binding>(
    BindingType::BASE,
    AliasOf({}, FullNameOf(view, relation),
            sdb::catalog::IsSession(table.header.oid)),
    std::move(types), std::move(names), binder->GenerateTableIndex()));
  return binder;
}

template<typename Visit>
void ForEachColumn(const ParsedExpression& expression, const Visit& visit) {
  if (!RowNames(expression).empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
      ERR_MSG("cannot use whole-row variable in column generation expression"),
      ERR_DETAIL(kDependsOnItself), CURSOR_POS(expression.GetQueryLocation()));
  }
  if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    const auto& column = downCast<ColumnRefExpression>(expression);
    if (column.resolved) {
      visit(column.GetColumnName());
    }
    return;
  }
  ParsedExpressionIterator::EnumerateChildren(
    expression,
    [&](const ParsedExpression& child) { ForEachColumn(child, visit); });
}

std::string_view KeyNoun(Constraint::Type type) noexcept {
  return type == Constraint::Type::Primary ? "primary key"
                                           : "unique constraint";
}

[[noreturn]] void ThrowOnVirtual(std::string_view constraints) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(constraints,
                          " on virtual generated columns are not "
                          "supported"));
}

const Column& RequireColumn(const TableDefinition& table,
                            const Identifier& name, std::string_view use = {}) {
  const auto* column = ColumnNamed(table, name);
  if (!column) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("column \"", name, "\"", use, " does not exist"),
      ERR_HINT(sdb::catalog::CaseHint(
        table.columns | std::views::transform(&Column::name), name)));
  }
  return *column;
}

const Constraint& ReferencedKey(const TableDefinition& parent,
                                std::string_view table,
                                const std::vector<Oid>& columns) {
  const auto throw_deferrable = [&](std::string_view noun) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("cannot use a deferrable ", noun,
                            " for referenced table \"", table, "\""));
  };
  if (columns.empty()) {
    const auto* key = sdb::connector::PrimaryKeyOf(parent);
    if (!key) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("there is no primary key for referenced table \"",
                              table, "\""));
    }
    if (key->IsDeferrable()) {
      throw_deferrable("primary key");
    }
    return *key;
  }
  const Constraint* deferrable = nullptr;
  for (const auto& key : parent.constraints) {
    if (!key.IsKey() || !absl::c_is_permutation(key.columns, columns)) {
      continue;
    }
    if (!key.IsDeferrable()) {
      return key;
    }
    deferrable = &key;
  }
  if (deferrable) {
    throw_deferrable("unique constraint");
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FOREIGN_KEY),
                  ERR_MSG("there is no unique constraint matching given keys "
                          "for referenced table \"",
                          table, "\""));
}

}  // namespace

TableBuilder::TableBuilder(Binder& binder, sdb::catalog::Change& change,
                           sdb::catalog::Header header,
                           const TableDefinition& definition)
  : _binder{binder},
    _change{change},
    _definition{std::make_shared<TableDefinition>(definition)},
    _table{std::move(header), _definition},
    _constraints_before{definition.constraints.size()} {}

LogicalType TableBuilder::BindType(const LogicalType& type,
                                   std::string_view column) {
  if (!_types) {
    _types = BinderOfTypesIn(_binder, _table.header.parent);
  }
  return BindStoredType(*_types, type, session_object, column);
}

void TableBuilder::AddColumn(const ParsedColumn& parsed, Oid oid) {
  const auto number = NewOid();
  auto& column = _definition->columns.emplace_back(Column{
    .oid = oid != 0 ? oid : number,
    .storage = number,
    .name = std::string{parsed.name},
    .type = parsed.type.id() == LogicalTypeId::ANY
              ? parsed.type
              : BindType(parsed.type, parsed.name),
    .content = parsed.content,
    .compression_level = parsed.compression_level,
    .compression = parsed.compression,
  });
  if (parsed.serial) {
    AddSequence(column, {}, {});
    AddNotNull(column.oid);
  } else if (parsed.identity) {
    AddIdentity(column, *parsed.identity);
    AddNotNull(column.oid);
  }
}

void TableBuilder::AddIdentity(Column& column, const ParsedIdentity& identity) {
  sdb::catalog::RequireIdentityType(column.type);
  const auto& name = identity.sequence;
  if (!name.schema.empty() &&
      name.schema != _change.Get(_table.header.parent).header.name) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("sequence must be in same schema as table it is linked to"));
  }
  AddSequence(column, name.name, identity.options);
  column.identity = identity.kind;
}

void TableBuilder::RequireNewName() const {
  Check(_binder.View(), _binder.CheckAs(), _change.Get(_table.header.parent),
        AclMode::Create)
    .Require();
}

void TableBuilder::AddSequence(Column& column, const Identifier& name,
                               SequenceOptions options) {
  RequireNewName();
  const auto& table = _table.header;
  const auto oid = NewOid();
  if (!options.type) {
    options.type = column.type;
  }
  auto definition = std::make_shared<sdb::catalog::SequenceDefinition>(
    sdb::catalog::NewSequence(options));
  definition->table = table.oid;
  definition->column = column.oid;
  definition->counter = oid;
  auto header = sdb::catalog::NewHeader(
    _change, Kind::Sequence, oid, table.parent,
    name.empty() ? sdb::catalog::FreeRelationName(
                     _change, table.parent,
                     absl::StrCat(table.name, "_", column.name, "_seq"))
                 : std::string{name},
    table.owner);
  header.owner = 0;
  auto sequence =
    ConstantExpression::String(SQLIdentifier::ToString(header.name));
  sequence->GetLiteralMutable().named_oid = oid;
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::move(sequence));
  column.value =
    FunctionExpression::Builtin(Identifier{"nextval"}, std::move(arguments));
  column.content = Column::Content::Default;
  sequences.push_back(
    _change.PutNamed({std::move(header), std::move(definition)}));
}

void TableBuilder::AddValues(std::span<const ParsedColumn> columns) {
  enum class State : uint8_t {
    Waiting,
    Entered,
    Done,
  };
  const std::span added{_definition->columns.end() - columns.size(),
                        columns.size()};
  irs::containers::FlatHashMap<std::string_view, size_t> generated;
  for (size_t i = 0; i != columns.size(); ++i) {
    if (columns[i].IsGenerated()) {
      generated.emplace(columns[i].name, i);
    }
  }
  const auto names = generated.empty()
                       ? nullptr
                       : BinderOfColumns(_binder, _change.After(), _table);
  std::vector<State> states(columns.size(), State::Waiting);
  const auto add = [&](this const auto& self, size_t i) -> void {
    const auto& parsed = columns[i];
    if (!parsed.value || states[i] == State::Done) {
      return;
    }
    if (states[i] == State::Entered) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG("cannot use generated column \"", parsed.name,
                              "\" in column generation expression"),
                      ERR_DETAIL(kDependsOnItself));
    }
    states[i] = State::Entered;
    if (parsed.IsGenerated()) {
      auto value = parsed.value->Copy();
      ExpressionBinder::QualifyColumnNames(*names, value);
      const auto add_first = [&](std::string_view name) {
        if (const auto it = generated.find(name); it != generated.end()) {
          self(it->second);
        }
      };
      ForEachColumn(*value, add_first);
      ParsedExpressionIterator::VisitExpressionClass(
        *value, ExpressionClass::POSITIONAL_REFERENCE,
        [&](const ParsedExpression& place) {
          const auto position =
            downCast<PositionalReferenceExpression>(place).Index();
          if (position != 0 && position <= _definition->columns.size()) {
            add_first(_definition->columns[position - 1].name);
          }
        });
    }
    SetValue(added[i], *parsed.value);
    states[i] = State::Done;
  };
  for (size_t i = 0; i != columns.size(); ++i) {
    add(i);
  }
  for (const auto& column : added) {
    if (column.content == Column::Content::Virtual &&
        column.type.ContainsDomain()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("virtual generated column \"", column.name,
                              "\" cannot have a domain type"));
    }
    sdb::catalog::CheckCodec(column.name, column.type, column.compression,
                             column.compression_level);
  }
}

void TableBuilder::SetValue(Column& column, const ParsedExpression& value) {
  const auto place = [&] {
    switch (column.content) {
      case Column::Content::Stored:
        return StoredPlace::StoredColumn;
      case Column::Content::Virtual:
        return StoredPlace::VirtualColumn;
      default:
        return StoredPlace::ColumnDefault;
    }
  }();
  auto stored = Store(_binder,
                      {.place = place,
                       .holder = _table,
                       .target = column.type,
                       .name = column.name,
                       .view = &_change.After()},
                      value);
  if (!session_object) {
    session_object = stored.session_object.get();
  }
  if (column.type.id() == LogicalTypeId::ANY) {
    column.type = std::move(stored.types.front());
  }
  column.value = std::move(stored.tree);
}

void TableBuilder::AddNotNull(Oid column, std::string name, bool validated) {
  auto& constraints = _definition->constraints;
  const auto it = absl::c_find_if(constraints, [&](const Constraint& known) {
    return known.type == Constraint::Type::NotNull &&
           known.columns.front() == column;
  });
  if (it == constraints.end()) {
    constraints.push_back({
      .oid = NewOid(),
      .type = Constraint::Type::NotNull,
      .validated = validated,
      .name = std::move(name),
      .columns = {column},
    });
    return;
  }
  if (name.empty() || it->name == name) {
    return;
  }
  if (it->name.empty()) {
    it->name = std::move(name);
    return;
  }
  const auto& column_name = ColumnOf(*_definition, column)->name;
  if (static_cast<size_t>(it - constraints.begin()) < _constraints_before) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("cannot create not-null constraint \"", name, "\" on column \"",
              column_name, "\" of table \"", _table.header.name, "\""),
      ERR_DETAIL("A not-null constraint named \"", it->name,
                 "\" already exists for this column."));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("conflicting not-null constraint names \"", it->name,
                          "\" and \"", name, "\""));
}

void TableBuilder::AddConstraint(const ParsedConstraint& parsed) {
  switch (parsed.type) {
    using enum Constraint::Type;
    case NotNull: {
      const auto& column =
        sdb::catalog::RequireColumn(_table, parsed.columns.front());
      if (column.content == Column::Content::Virtual) {
        ThrowOnVirtual("not-null constraints");
      }
      AddNotNull(column.oid, std::string{parsed.name}, parsed.validated);
      return;
    }
    case Check:
      AddCheck(parsed);
      return;
    case Unique:
    case Primary:
      AddKey(parsed);
      return;
    case Foreign:
      AddReference(parsed);
      return;
  }
}

void TableBuilder::AddCheck(const ParsedConstraint& parsed) {
  auto stored = Store(_binder,
                      {.place = StoredPlace::TableCheck,
                       .holder = _table,
                       .view = &_change.After()},
                      *parsed.check);
  if (!session_object) {
    session_object = stored.session_object.get();
  }
  _definition->constraints.push_back({
    .oid = NewOid(),
    .type = Constraint::Type::Check,
    .validated = parsed.validated,
    .name = std::string{parsed.name},
    .check = std::move(stored.tree),
  });
}

void TableBuilder::AddKey(const ParsedConstraint& parsed) {
  const bool primary = parsed.type == Constraint::Type::Primary;
  if (primary && sdb::connector::PrimaryKeyOf(*_definition)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("multiple primary keys for table \"",
                            _table.header.name, "\" are not allowed"));
  }
  RequireNewName();
  Constraint key{
    .oid = NewOid(),
    .index = NewOid(),
    .type = parsed.type,
    .check_mode = parsed.check_mode,
    .name = std::string{parsed.name},
  };
  key.columns.reserve(parsed.columns.size());
  for (const auto& name : parsed.columns) {
    const auto& column = RequireColumn(*_definition, name, " named in key");
    if (column.content == Column::Content::Virtual) {
      ThrowOnVirtual(primary ? "primary keys" : "unique constraints");
    }
    if (absl::c_linear_search(key.columns, column.oid)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("column \"", column.name, "\" appears twice in ",
                KeyNoun(parsed.type), primary ? " constraint" : ""));
    }
    key.columns.push_back(column.oid);
  }
  if (primary) {
    for (const auto column : key.columns) {
      AddNotNull(column);
    }
  }
  _definition->constraints.push_back(std::move(key));
}

const Object& TableBuilder::Referenced(const sdb::catalog::Relation& relation,
                                       const QualifiedName& written) {
  const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation);
  if (std::holds_alternative<sdb::catalog::RemoteRelation>(relation) ||
      (local && local->directory)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("a foreign key cannot reference \"",
                            absl::StrJoin(written.Parts(), "."),
                            "\" because it is in another database"));
  }
  if (!local || local->part != 0 || local->object->header.kind != Kind::Table) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("referenced relation \"", written.name, "\" is not a table"));
  }
  const auto& parent = *local->object;
  if (parent.header.oid == _table.header.oid) {
    return _table;
  }
  const bool temporary = sdb::catalog::IsSession(_table.header.oid);
  if (sdb::catalog::IsSession(parent.header.oid) != temporary) {
    const std::string_view persistence = temporary ? "temporary" : "permanent";
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG("constraints on ", persistence, " tables may reference only ",
              persistence, " tables"));
  }
  if (const auto& after = _change.After();
      after.PlaceOf(parent) != after.PlaceOf(_table)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("a foreign key cannot reference \"",
              absl::StrJoin(written.Parts(), "."),
              "\" because it is in another database"),
      ERR_HINT(written.place.empty()
                 ? "Write the database of the table in front of the name when "
                   "it isn't the current one."
                 : ""));
  }
  return parent;
}

LogicalType TypeOfKey(const LogicalType& type) {
  const auto base = type.Base();
  return base.id() == LogicalTypeId::ENUM ? base : base.WithoutName();
}

void CheckReferencedTypes(const sdb::catalog::CatalogView& view,
                          const Object& table, const Constraint& reference,
                          const TableDefinition& parent) {
  const auto& definition = table.As<TableDefinition>();
  for (size_t i = 0; i != reference.columns.size(); ++i) {
    const auto& own = *ColumnOf(definition, reference.columns[i]);
    const auto& other = *ColumnOf(parent, reference.referenced_columns[i]);
    const auto own_type = TypeOfKey(own.type);
    const auto key_type = TypeOfKey(other.type);
    if (CastRules::ImplicitCast(own_type, key_type) >= 0 ||
        (sdb::pg::HaveCommonEquality(own_type, key_type) &&
         BoundCastExpression::CastIsInvertible(key_type, own_type))) {
      continue;
    }
    const sdb::catalog::Printer printer{view, view.PlaceOf(table)};
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(
        "foreign key constraint \"",
        reference.name.empty()
          ? sdb::catalog::DefaultConstraintName(
              table.header, sdb::catalog::NamesOfColumns(definition), reference)
          : reference.name,
        "\" cannot be implemented"),
      ERR_DETAIL(
        "Key columns \"", own.name, "\" of the referencing table and \"",
        other.name, "\" of the referenced table are of incompatible types: ",
        printer.SqlType(own.type), " and ", printer.SqlType(other.type), "."));
  }
}

void TableBuilder::AddReference(const ParsedConstraint& parsed) {
  const auto& after = _change.After();
  const auto& names = _binder.GetLookup();
  const sdb::catalog::Lookup lookup{_binder.context, after, names.Scope(),
                                    names.ActsAs()};
  const auto relation =
    lookup.GetRelation(Asked{.name = parsed.referenced_table});
  const auto& parent = Referenced(relation, parsed.referenced_table);
  const auto& definition = parent.As<TableDefinition>();
  Constraint key{
    .oid = NewOid(),
    .referenced_table = parent.header.oid,
    .type = Constraint::Type::Foreign,
    .validated = parsed.validated,
    .check_mode = parsed.check_mode,
    .name = std::string{parsed.name},
  };
  constexpr std::string_view kUse = " referenced in foreign key constraint";
  for (const auto& name : parsed.columns) {
    const auto& column = RequireColumn(*_definition, name, kUse);
    if (column.content == Column::Content::Virtual) {
      ThrowOnVirtual("foreign key constraints");
    }
    key.columns.push_back(column.oid);
  }
  for (const auto& name : parsed.referenced_columns) {
    const auto& column = RequireColumn(definition, name, kUse);
    if (absl::c_linear_search(key.referenced_columns, column.oid)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FOREIGN_KEY),
                      ERR_MSG("foreign key referenced-columns list must not "
                              "contain duplicates"));
    }
    key.referenced_columns.push_back(column.oid);
  }
  const auto& referenced =
    ReferencedKey(definition, parent.header.name, key.referenced_columns);
  key.referenced_key = referenced.oid;
  if (key.referenced_columns.empty()) {
    key.referenced_columns = referenced.columns;
  }
  if (&parent != &_table) {
    Check(_binder.View(), _binder.CheckAs(), parent, key.referenced_columns,
          AclMode::References)
      .Require();
  }
  if (key.columns.size() != key.referenced_columns.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FOREIGN_KEY),
                    ERR_MSG("number of referencing and referenced columns for "
                            "foreign key disagree"));
  }
  CheckReferencedTypes(after, _table, key, definition);
  _definition->constraints.push_back(std::move(key));
}

void TableBuilder::SetSort(std::span<const ParsedSortKey> sort) {
  std::vector<sdb::catalog::SortKey> keys;
  keys.reserve(sort.size());
  for (const auto& parsed : sort) {
    const auto& expression = *parsed.expression;
    if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF ||
        downCast<ColumnRefExpression>(expression).IsQualified()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("SORTED BY takes column names, not \"",
                              expression.ToString(), "\""));
    }
    const auto& name =
      downCast<ColumnRefExpression>(expression).GetColumnName();
    const auto& column = RequireColumn(*_definition, name);
    if (column.IsGenerated()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SORTED BY cannot use generated column \"", name, "\""));
    }
    std::unique_ptr<Expression> probe =
      std::make_unique<BoundReferenceExpression>(column.type, storage_t{0});
    if (ExpressionBinder::PushCollation(_binder.context, probe, column.type,
                                        CollationType::SORT_KEY_COLLATIONS)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "SORTED BY cannot use column \"", name, "\" of type ",
          sdb::catalog::Printer{_binder.View(), _binder.View().PlaceOf(_table)}
            .Type(column.type),
          column.type.id() == LogicalTypeId::VARCHAR
            ? " because its values are compared by a collation"
            : ""));
    }
    const auto [type, nulls] =
      _binder.ResolveOrder({parsed.order, parsed.nulls, nullptr});
    auto tree = std::make_shared<ColumnRefExpression>(name);
    tree->column = column.oid;
    keys.push_back({
      .expression = std::move(tree),
      .order = type,
      .nulls = nulls,
    });
  }
  _definition->sort = std::move(keys);
}

void TableBuilder::NameConstraints() {
  sdb::catalog::NameConstraints(_change, _table.header, *_definition);
}

}  // namespace duckdb
