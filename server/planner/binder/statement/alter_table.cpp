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
#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>

#include <atomic>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/catalog/statement/sequence.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/dml/table_rewrite.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/binder/statement/struct_fields.hpp"
#include "server/planner/binder/statement/table_builder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/index/form.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/writes.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Column;
using sdb::catalog::ColumnNamed;
using sdb::catalog::ColumnOf;
using sdb::catalog::Constraint;
using sdb::catalog::Dropped;
using sdb::catalog::IndexDefinition;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::RunScope;
using sdb::catalog::TableDefinition;
using sdb::catalog::TriggerDefinition;
using sdb::catalog::TypeUsers;
using sdb::catalog::ViewDefinition;

namespace {

constexpr std::string_view kAlterTable = "ALTER_TABLE";
constexpr std::string_view kAlterView = "ALTER_VIEW";

using Info = AlterTableInfo;
using Action = AlterTableInfo::Action;

enum class Pass : uint8_t {
  Drop,
  Type,
  Add,
  Rule,
  Rest,
};

Pass PassOf(const Action& action) {
  return std::visit(absl::Overload{
                      [](const Info::DropConstraint&) { return Pass::Drop; },
                      [](const Info::DropIdentity&) { return Pass::Drop; },
                      [](const Info::DropColumn& drop) {
                        return drop.column.size() == 1 ? Pass::Drop
                                                       : Pass::Type;
                      },
                      [](const Info::RenameColumn&) { return Pass::Type; },
                      [](const Info::SetColumnType&) { return Pass::Type; },
                      [](const Info::AddColumn& add) {
                        return add.parent.empty() ? Pass::Add : Pass::Type;
                      },
                      [](const Info::SetNotNull& set) {
                        return set.not_null ? Pass::Rule : Pass::Drop;
                      },
                      [](const Info::SetDefault& set) {
                        return set.value ? Pass::Rule : Pass::Drop;
                      },
                      [](const Info::AddConstraint&) { return Pass::Rule; },
                      [](const auto&) { return Pass::Rest; },
                    },
                    action);
}

std::string_view NameOf(const Action& action) {
  using Name = std::string_view;
  return std::visit(
    absl::Overload{
      [](const Info::AddColumn&) -> Name { return "ADD COLUMN"; },
      [](const Info::DropColumn&) -> Name { return "DROP COLUMN"; },
      [](const Info::RenameColumn&) -> Name { return "RENAME COLUMN"; },
      [](const Info::SetColumnType&) -> Name {
        return "ALTER COLUMN ... SET DATA TYPE";
      },
      [](const Info::SetDefault&) -> Name {
        return "ALTER COLUMN ... SET DEFAULT";
      },
      [](const Info::SetNotNull& set) -> Name {
        return set.not_null ? "ALTER COLUMN ... SET NOT NULL"
                            : "ALTER COLUMN ... DROP NOT NULL";
      },
      [](const Info::AddIdentity&) -> Name {
        return "ALTER COLUMN ... ADD IDENTITY";
      },
      [](const Info::SetIdentity&) -> Name { return "ALTER COLUMN ... SET"; },
      [](const Info::DropIdentity&) -> Name {
        return "ALTER COLUMN ... DROP IDENTITY";
      },
      [](const Info::SetCompression&) -> Name {
        return "ALTER COLUMN ... SET COMPRESSION";
      },
      [](const Info::AddConstraint&) -> Name { return "ADD CONSTRAINT"; },
      [](const Info::ValidateConstraint&) -> Name {
        return "VALIDATE CONSTRAINT";
      },
      [](const Info::DropConstraint&) -> Name { return "DROP CONSTRAINT"; },
      [](const Info::AlterConstraint&) -> Name { return "ALTER CONSTRAINT"; },
      [](const Info::RenameConstraint&) -> Name { return "RENAME CONSTRAINT"; },
      [](const Info::SetTriggerFiring& set) -> Name {
        return set.firing == TriggerFiring::DISABLED ? "DISABLE TRIGGER"
                                                     : "ENABLE TRIGGER";
      },
      [](const Info::SetSort&) -> Name { return "SET SORTED BY"; },
      [](const Info::SetPartition&) -> Name { return "SET PARTITIONED BY"; },
      [](const Info::SetOptions&) -> Name { return "SET (...)"; },
      [](const Info::ResetOptions&) -> Name { return "RESET (...)"; },
    },
    action);
}

[[noreturn]] void ThrowCannot(const Action& action, const Object& relation) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
    ERR_MSG("ALTER action ", NameOf(action),
            " cannot be performed on relation \"", relation.header.name, "\""),
    ERR_DETAIL(sdb::catalog::NotSupportedFor(relation.header.kind)));
}

[[noreturn]] void ThrowNested(std::string_view change) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(change, " is not yet supported"));
}

const Identifier& TopLevel(const Info::Path& path, std::string_view change) {
  if (path.size() != 1) {
    ThrowNested(change);
  }
  return path.front();
}

[[noreturn]] void ThrowIsIdentity(const Object& table, const Column& column,
                                  std::string_view hint = {}) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("column \"", column.name, "\" of relation \"",
                          table.header.name, "\" is an identity column"),
                  ERR_HINT(hint));
}

[[noreturn]] void ThrowNoIdentity(const Object& table, const Column& column) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                  ERR_MSG("column \"", column.name, "\" of relation \"",
                          table.header.name, "\" is not an identity column"));
}

const Object& SequenceOf(const sdb::catalog::CatalogView& view,
                         const Column& column) {
  return view.Get(sdb::catalog::UsesOf(*column.value).front());
}

void DropIdentity(Change& change, const Object& table,
                  const Info::DropIdentity& drop) {
  const auto& column = sdb::catalog::RequireColumn(
    table, TopLevel(drop.column, "Dropping the identity of a nested field"));
  if (column.identity == Column::Identity::None) {
    if (!drop.if_exists) {
      ThrowNoIdentity(table, column);
    }
    change.Notice(absl::StrCat("column \"", column.name, "\" of relation \"",
                               table.header.name,
                               "\" is not an identity column, skipping"));
    return;
  }
  const Dropped dropped[] = {{&table, column.oid, true},
                             {&SequenceOf(change.View(), column)}};
  Drop(change, dropped, false);
}

void DropDefault(Change& change, const Object& table,
                 const Info::SetDefault& set) {
  const auto& column = sdb::catalog::RequireColumn(
    table, TopLevel(set.column, "Setting a default value on a nested field"));
  if (column.IsGenerated()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("cannot set a default for generated column \"",
                            column.name, "\""));
  }
  if (column.identity != Column::Identity::None) {
    ThrowIsIdentity(
      table, column,
      "Use ALTER TABLE ... ALTER COLUMN ... DROP IDENTITY instead.");
  }
  if (column.value) {
    const Dropped dropped{&table, column.oid, true};
    Drop(change, {&dropped, 1}, false);
  }
}

void DropNotNull(Change& change, const Object& table,
                 const Info::SetNotNull& set) {
  const auto& column = sdb::catalog::RequireColumn(
    table,
    TopLevel(set.column, "Dropping a NOT NULL constraint on a nested field"));
  if (column.identity != Column::Identity::None) {
    ThrowIsIdentity(table, column);
  }
  const auto& definition = table.As<TableDefinition>();
  if (const auto* key = sdb::connector::PrimaryKeyOf(definition);
      key && absl::c_linear_search(key->columns, column.oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG("column \"", column.name, "\" is in a primary key"));
  }
  const auto it =
    absl::c_find_if(definition.constraints, [&](const Constraint& constraint) {
      return constraint.type == Constraint::Type::NotNull &&
             constraint.columns.front() == column.oid;
    });
  if (it != definition.constraints.end()) {
    const Dropped dropped{&table, it->oid};
    Drop(change, {&dropped, 1}, false);
  }
}

template<typename Found>
void DropPart(Change& change, const Object& table, std::string_view noun,
              const Identifier& name, const Found* found, bool if_exists,
              bool cascade) {
  if (found) {
    const Dropped dropped{&table, found->oid};
    Drop(change, {&dropped, 1}, cascade);
    return;
  }
  SDB_ASSERT(if_exists);
  change.Notice(absl::StrCat(noun, " \"", name, "\" of relation \"",
                             table.header.name, "\" does not exist, skipping"));
}

void DropParts(ClientContext& context, const RunScope* scope, Oid oid,
               std::span<const Action> actions) {
  Change change{context, scope};
  for (const auto& action : actions) {
    if (PassOf(action) != Pass::Drop) {
      continue;
    }
    const auto& table = change.Get(oid);
    const auto& definition = table.As<TableDefinition>();
    std::visit(
      absl::Overload{
        [&](const Info::DropColumn& drop) {
          const auto& name = drop.column.front();
          DropPart(change, table, "column", name,
                   drop.if_exists ? ColumnNamed(definition, name)
                                  : &sdb::catalog::RequireColumn(table, name),
                   drop.if_exists, drop.cascade);
        },
        [&](const Info::DropIdentity& drop) {
          DropIdentity(change, table, drop);
        },
        [&](const Info::DropConstraint& drop) {
          DropPart(change, table, "constraint", drop.name,
                   drop.if_exists
                     ? ConstraintNamed(definition, drop.name)
                     : &sdb::catalog::RequireConstraint(table, drop.name),
                   drop.if_exists, drop.cascade);
        },
        [&](const Info::SetDefault& set) { DropDefault(change, table, set); },
        [&](const Info::SetNotNull& set) { DropNotNull(change, table, set); },
        [](const auto&) {},
      },
      action);
  }
  std::move(change).Apply();
}

struct Conversion {
  Oid column = 0;
  std::unique_ptr<ParsedExpression> value;
};

struct AddedColumn {
  Oid column = 0;
  sdb::catalog::StoredExpression value;
};

struct Child {
  Oid table = 0;
  std::vector<Constraint> references;
};

bool IsNull(const ParsedExpression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::CONSTANT &&
         downCast<ConstantExpression>(expression).GetLiteral().IsNull();
}

std::unique_ptr<Expression> BindCheck(Binder& binder, const Object& table,
                                      const Constraint& constraint) {
  return RowBinder::BindOfRow(binder.context, binder.GetRunScope().get(), table,
                              *constraint.check, LogicalType::BOOLEAN,
                              RowBinder::kCheck);
}

bool TakesTypeOfColumn(const ParsedExpression& value) {
  return value.GetExpressionClass() == ExpressionClass::CONSTANT &&
         downCast<ConstantExpression>(value).GetLiteral().kind ==
           LiteralKind::STRING;
}

using RenewedOids = irs::containers::FlatHashMap<Oid, Oid>;

void RenewParts(sdb::catalog::Header& header, const RenewedOids& renewed) {
  for (auto& part : header.parts) {
    if (const auto it = renewed.find(part.oid); it != renewed.end()) {
      part.oid = it->second;
    }
  }
  absl::c_sort(header.parts, sdb::catalog::PartLess{});
}

void VerifyKeys(ClientContext& context, const Object& after,
                std::span<const Oid> wanted) {
  const auto oid = after.header.oid;
  auto& writes = sdb::ConnectionContext::Get(context).Transaction().Writes();
  for (const auto& spec : sdb::search::KeysOf(
         sdb::ConnectionContext::Get(context).View().VersionOf(oid),
         after.As<TableDefinition>(), oid)) {
    if (!spec.validated || !absl::c_linear_search(wanted, spec.oid)) {
      continue;
    }
    if (spec.kind == sdb::search::KeyKind::Unique) {
      writes.VerifyUniqueKey(context, after, spec);
    } else {
      writes.VerifyReferences(context, after, spec);
    }
  }
}

template<typename Detached>
std::optional<Child> Detach(Change& change, Oid oid, Detached&& is_detached) {
  const auto& table = change.Get(oid);
  auto definition =
    std::make_shared<TableDefinition>(table.As<TableDefinition>());
  Child child{.table = oid};
  std::erase_if(definition->constraints, [&](const Constraint& constraint) {
    const bool detached = is_detached(constraint);
    if (detached) {
      child.references.push_back(constraint);
    }
    return detached;
  });
  if (child.references.empty()) {
    return std::nullopt;
  }
  change.Put(table, std::move(definition));
  return child;
}

void Attach(ClientContext& context, const RunScope* scope,
            std::span<const Child> children, RenewedOids& renewed) {
  for (const auto& [oid, references] : children) {
    Change change{context, scope};
    const auto& before = change.Get(oid);
    Object after{before.header, nullptr, before.running};
    auto definition =
      std::make_shared<TableDefinition>(before.As<TableDefinition>());
    std::vector<Oid> attached;
    for (auto reference : references) {
      const auto old = std::exchange(
        reference.oid, change.NewOid(sdb::catalog::IsSession(oid)));
      renewed.emplace(old, reference.oid);
      if (const auto it = renewed.find(reference.referenced_key);
          it != renewed.end()) {
        reference.referenced_key = it->second;
      }
      attached.push_back(reference.oid);
      definition->constraints.push_back(std::move(reference));
    }
    after.definition = definition;
    RenewParts(after.header, renewed);
    const auto& view = change.View();
    for (const auto& constraint : definition->constraints) {
      if (absl::c_linear_search(attached, constraint.oid)) {
        CheckReferencedTypes(
          view, after, constraint,
          view.Get(constraint.referenced_table).As<TableDefinition>());
      }
    }
    sdb::connector::RewriteTable(context, before, {.table = definition});
    VerifyKeys(context, after, attached);
    change.Put(std::move(after));
    std::move(change).Apply();
  }
}

class TableAlteration final {
 public:
  TableAlteration(Binder& binder, Change& draft, const Object& before)
    : _binder{binder},
      _context{binder.context},
      _draft{draft},
      _before{before},
      _table{binder, draft, before.header, before.As<TableDefinition>()} {}

  void Do(std::span<const Action> actions) {
    for (const auto pass : {Pass::Type, Pass::Add, Pass::Rule, Pass::Rest}) {
      for (const auto& action : actions) {
        if (PassOf(action) == pass) {
          std::visit([&](const auto& change) { Take(change); }, action);
        }
      }
      if (pass == Pass::Rule) {
        AddConstraints();
      }
    }
    Finish();
  }

  void Retype(const Object& type, std::span<const Oid> indexes) {
    _retyped = type.header.name;
    _naming_type = indexes;
    const auto changed = TypeOf(type);
    for (const auto& before : _before.As<TableDefinition>().columns) {
      if (!sdb::catalog::HoldsType(before.type, changed.Oid())) {
        continue;
      }
      const Identifier name{before.name};
      auto& column = ColumnToChange(name);
      auto type = sdb::catalog::Retyped(before.type, changed);
      if (column.content == Column::Content::Virtual) {
        column.type = std::move(type);
        continue;
      }
      RequireNotSorted(column);
      Convert(column, std::move(type),
              std::make_unique<ColumnRefExpression>(name));
    }
    Finish();
  }

  void Finish() {
    _table.NameConstraints();
    if (_table.session_object && !sdb::catalog::IsSession(_before.header.oid)) {
      ThrowUsesTemporary(_binder, *_table.session_object,
                         absl::StrCat("table \"", _before.header.name, "\""));
    }
    Change{_context, _binder.GetRunScope().get()}.Put(After());
  }

  const RenewedOids& Renewed() const { return _renewed; }

  Object After() const {
    return {_table.Table().header, _table.Table().definition, _before.running};
  }

  std::vector<Oid> RulesToVerify() {
    std::vector<Oid> rules;
    for (const auto& constraint : Definition().constraints) {
      if (!sdb::search::IsRule(constraint) ||
          constraint.type == Constraint::Type::Primary) {
        continue;
      }
      const bool touched = IsTouched(constraint);
      if (!constraint.validated) {
        if (touched && constraint.check) {
          static_cast<void>(RowBinder::BindUnchecked(
            _context, _table.Table(), *constraint.check, LogicalType::BOOLEAN,
            RowBinder::kCheck));
        }
        continue;
      }
      if (touched || !IsOld(constraint.oid) ||
          absl::c_linear_search(_validated, constraint.oid)) {
        if (constraint.type != Constraint::Type::NotNull ||
            !absl::c_linear_search(_never_null, constraint.columns.front())) {
          rules.push_back(constraint.oid);
        }
      }
    }
    return rules;
  }

  void Apply(const RunScope* scope) {
    const auto oid = _before.header.oid;
    MakeSequences(scope);
    RenewKeys();
    ConvertIndexes();
    const auto children = DetachChildren(scope);
    auto after = After();
    RenewParts(after.header, _renewed);
    const bool claimed = Rewrite(after);
    Verify(after, claimed);
    Change change{_context, scope};
    const auto& now = change.Get(oid);
    auto header = now.header;
    RenewParts(header, _renewed);
    change.PutNamed({std::move(header), after.definition, now.running});
    for (auto& index : _indexes) {
      change.Put(change.Get(index.header.oid), std::move(index.definition));
    }
    for (auto& [trigger, definition] : _triggers) {
      change.Put(change.Get(trigger), std::move(definition));
    }
    for (const auto& [sequence, wanted] : _sequences) {
      ChangeSequence(change, change.Get(sequence), wanted);
    }
    for (const auto& notice : _notices) {
      change.Notice(notice);
    }
    std::move(change).Apply();
    Attach(_context, scope, children, _renewed);
  }

 private:
  TableDefinition& Definition() { return _table.Definition(); }

  std::string Refusal() {
    return _conversions.empty()
             ? absl::StrCat("cannot alter type \"", _retyped, "\"")
             : absl::StrCat(
                 "cannot alter type of column \"",
                 ColumnOf(Definition(), _conversions.front().column)->name,
                 "\"");
  }

  bool IsOld(Oid constraint) const {
    return absl::c_any_of(
      _before.As<TableDefinition>().constraints,
      [&](const Constraint& before) { return before.oid == constraint; });
  }

  Conversion* ConversionOf(Oid column) {
    return irs::FindBy(_conversions, &Conversion::column, column);
  }

  bool IsTouched(const Constraint& constraint) {
    return absl::c_any_of(_conversions, [&](const Conversion& conversion) {
      return constraint.check
               ? sdb::catalog::Reads(*constraint.check, conversion.column)
               : absl::c_linear_search(constraint.columns, conversion.column);
    });
  }

  Column& ColumnToChange(const Identifier& name) {
    const auto oid = sdb::catalog::RequireColumn(_table.Table(), name).oid;
    return *absl::c_find_if(Definition().columns, [&](const Column& column) {
      return column.oid == oid;
    });
  }

  Column& ColumnToConvert(const Identifier& name) {
    auto& column = ColumnToChange(name);
    if (column.IsGenerated()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Changing types of generated columns is not supported yet"));
    }
    for (const auto& other : Definition().columns) {
      if (other.IsGenerated() &&
          sdb::catalog::Reads(*other.value, column.oid)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("cannot alter type of a column used by a generated column"),
          ERR_DETAIL("Column \"", column.name,
                     "\" is used by generated column \"", other.name, "\"."));
      }
    }
    RequireNotSorted(column);
    return column;
  }

  void RequireNotSorted(const Column& column) {
    for (const auto& key : Definition().sort) {
      if (sdb::catalog::Reads(*key.expression, column.oid)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
          ERR_MSG("cannot alter column \"", column.name,
                  "\" because it is part of the sort key of relation \"",
                  _before.header.name, "\""));
      }
    }
  }

  void Convert(Column& column, LogicalType type,
               std::unique_ptr<ParsedExpression> value) {
    if (auto* known = ConversionOf(column.oid)) {
      known->value = std::move(value);
    } else {
      _conversions.emplace_back(column.oid, std::move(value));
    }
    column.type = std::move(type);
    column.storage = _table.NewOid();
    sdb::catalog::CheckCodec(column.name, column.type, column.compression,
                             column.compression_level);
  }

  void ConvertField(const Identifier& name, std::span<const Identifier> path,
                    const FieldAction& action, bool tolerate) {
    auto& column = ColumnToConvert(name);
    auto changed = ChangeField(column.type, path, action, tolerate);
    if (!changed) {
      return;
    }
    const auto* known = ConversionOf(column.oid);
    auto value = changed->Convert(
      known ? known->value->Copy()
            : std::make_unique<ColumnRefExpression>(Identifier{column.name}));
    if (column.value) {
      column.value = changed->Convert(column.value->Copy());
    }
    Convert(column, std::move(changed->type), std::move(value));
  }

  bool ConvertsDefault(const Column& column) {
    try {
      auto value =
        RowBinder::BindUnchecked(_context, _table.Table(), *column.value,
                                 LogicalType::ANY, RowBinder::kDefault);
      if (!CastFunctionSet::Get().HasCast(_context, value->GetReturnType(),
                                          column.type)) {
        return false;
      }
      value = BoundCastExpression::AddCastToType(_context, std::move(value),
                                                 column.type);
      if (value->IsFoldable()) {
        ExpressionExecutor::EvaluateScalar(_context, *value, true);
      }
      return true;
    } catch (const irs::SqlError&) {
      return false;
    }
  }

  void CheckDefault(const Column& column) {
    if (!ConvertsDefault(column)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("default for column \"", column.name,
                              "\" cannot be cast automatically to type ",
                              TypeName(column.type)));
    }
  }

  std::string TypeName(const LogicalType& type) const {
    const auto& view = _binder.View();
    return sdb::catalog::Printer{view, view.PlaceOf(_before)}.SqlType(type);
  }

  void RequireCast(const Column& column, const LogicalType& type,
                   const ParsedExpression* expression) const {
    const auto from =
      expression ? RowBinder::BindOfRow(_context, _binder.GetRunScope().get(),
                                        _before, *expression, LogicalType::ANY,
                                        RowBinder::kTransform)
                     ->GetReturnType()
                 : column.type;
    if (CastFunctionSet::Get().HasCast(_context, from, type)) {
      return;
    }
    const auto name = TypeName(type);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(expression ? "result of USING clause for column \"" : "column \"",
              column.name, "\" cannot be cast automatically to type ", name),
      ERR_HINT(expression
                 ? std::string{"You might need to add an explicit cast."}
                 : absl::StrCat("You might need to specify \"USING ",
                                SQLIdentifier::ToString(column.name),
                                "::", name, "\".")));
  }

  void Take(const Info::SetColumnType& set) {
    auto& column = ColumnToConvert(
      TopLevel(set.column, "Changing the type of a nested field"));
    if (ConversionOf(column.oid)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot alter type of column \"", column.name, "\" twice"));
    }
    std::unique_ptr<ParsedExpression> value;
    if (set.expression) {
      value = set.expression->Copy();
    } else {
      value = std::make_unique<ColumnRefExpression>(Identifier{column.name});
    }
    auto type = set.type ? _table.BindType(*set.type, column.name)
                         : RowBinder::BindOfRow(
                             _context, _binder.GetRunScope().get(), _before,
                             *value, LogicalType::ANY, RowBinder::kTransform)
                             ->GetReturnType();
    if (!set.expression && type.EqualsIncludingCollation(column.type)) {
      return;
    }
    if (set.type) {
      RequireCast(column, type, set.expression.get());
    }
    if (column.value && column.type.id() != LogicalTypeId::VARCHAR &&
        TakesTypeOfColumn(*column.value)) {
      _table.SetValue(column,
                      CastExpression{column.type, column.value->Copy()});
    }
    if (column.identity != Column::Identity::None) {
      sdb::catalog::RequireIdentityType(type);
      ChangeSequenceOf(column, {.options = {.type = type}});
    }
    Convert(column, std::move(type), std::move(value));
    if (column.value) {
      CheckDefault(column);
    }
  }

  void Take(const Info::RenameColumn& rename) {
    ConvertField(rename.column.front(), rename.column,
                 RenamedField{rename.new_name}, false);
  }

  void Take(const Info::DropColumn& drop) {
    const auto& name = drop.column.front();
    if (drop.if_exists && !ColumnNamed(Definition(), name)) {
      _notices.push_back(absl::StrCat("column \"", name, "\" of relation \"",
                                      _before.header.name,
                                      "\" does not exist, skipping"));
      return;
    }
    ConvertField(name, drop.column, DroppedField{}, drop.if_exists);
  }

  void Take(const Info::AddColumn& add) {
    const auto& name = add.column.name;
    if (!add.parent.empty()) {
      AddField(add);
      return;
    }
    if (add.if_not_exists && ColumnNamed(Definition(), name)) {
      _notices.push_back(absl::StrCat("column \"", name, "\" of relation \"",
                                      _before.header.name,
                                      "\" already exists, skipping"));
      return;
    }
    sdb::catalog::CheckColumnIsNew(_table.Table(), name);
    _table.AddColumn(add.column);
    _table.AddValues({&add.column, 1});
    const auto& column = Definition().columns.back();
    _added.push_back({column.oid, column.value});
    if (add.column.serial || add.column.identity) {
      _never_null.push_back(column.oid);
    }
    for (const auto& constraint : add.constraints) {
      _constraints.push_back(&constraint);
    }
  }

  void AddField(const Info::AddColumn& add) {
    auto path = add.parent;
    path.push_back(add.column.name);
    const auto type = _table.BindType(add.column.type, add.column.name);
    ConvertField(
      path.front(), path,
      AddedField{add.column.value
                   ? EvaluateOption(_binder, *add.column.value, "DEFAULT")
                       .CastAs(_context, type)
                   : Value{type}},
      add.if_not_exists);
  }

  void Take(const Info::SetDefault& set) {
    auto& column = ColumnToChange(
      TopLevel(set.column, "Setting a default value on a nested field"));
    if (column.IsGenerated()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("cannot set a default for generated column \"",
                              column.name, "\""));
    }
    if (column.identity != Column::Identity::None) {
      ThrowIsIdentity(_before, column);
    }
    column.content = Column::Content::Default;
    _table.SetValue(column, *set.value);
  }

  void ChangeSequenceOf(const Column& column, SequenceChange wanted) {
    _sequences.emplace_back(SequenceOf(_draft.View(), column).header.oid,
                            std::move(wanted));
  }

  void Take(const Info::AddIdentity& add) {
    auto& column = ColumnToChange(
      TopLevel(add.column, "Adding an identity to a nested field"));
    sdb::catalog::RequireIdentityType(column.type);
    const auto refuse = [&](std::string_view why) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                      ERR_MSG("column \"", column.name, "\" of relation \"",
                              _before.header.name, "\" ", why));
    };
    if (absl::c_none_of(Definition().constraints,
                        [&](const Constraint& constraint) {
                          return constraint.type == Constraint::Type::NotNull &&
                                 constraint.columns.front() == column.oid;
                        })) {
      refuse("must be declared NOT NULL before identity can be added");
    }
    if (column.identity != Column::Identity::None) {
      refuse("is already an identity column");
    }
    if (column.value) {
      refuse("already has a default value");
    }
    _table.AddIdentity(column, add.identity);
  }

  void Take(const Info::SetIdentity& set) {
    auto& column = ColumnToChange(
      TopLevel(set.column, "Changing the identity of a nested field"));
    if (column.identity == Column::Identity::None) {
      ThrowNoIdentity(_before, column);
    }
    if (set.kind) {
      column.identity = *set.kind;
    }
    ChangeSequenceOf(column, set.change);
  }

  void Take(const Info::SetNotNull& set) {
    const ParsedConstraint not_null{
      .type = Constraint::Type::NotNull,
      .columns = {TopLevel(set.column,
                           "Setting a NOT NULL constraint on a "
                           "nested field")},
    };
    _table.AddConstraint(not_null);
  }

  void Take(const Info::AddConstraint& add) {
    _constraints.push_back(&add.constraint);
  }

  void AddConstraints() {
    using enum Constraint::Type;
    for (const auto type : {NotNull, Primary, Unique, Check, Foreign}) {
      for (const auto* constraint : _constraints) {
        if (constraint->type == type) {
          _table.AddConstraint(*constraint);
        }
      }
    }
  }

  Constraint& ConstraintNamed(const Identifier& name) {
    const auto oid = sdb::catalog::RequireConstraint(_table.Table(), name).oid;
    return *absl::c_find_if(
      Definition().constraints,
      [&](const Constraint& candidate) { return candidate.oid == oid; });
  }

  void Take(const Info::AlterConstraint& alter) {
    auto& constraint = ConstraintNamed(alter.name);
    if (constraint.type != Constraint::Type::Foreign) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("constraint \"", constraint.name, "\" of relation \"",
                _before.header.name, "\" is not a foreign key constraint"));
    }
    constraint.check_mode = alter.check_mode;
  }

  void Take(const Info::ValidateConstraint& validate) {
    auto& constraint = ConstraintNamed(validate.name);
    if (constraint.IsKey()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("cannot validate constraint \"", constraint.name,
                "\" of relation \"", _before.header.name, "\""),
        ERR_DETAIL("This operation is not supported for this type of "
                   "constraint."));
    }
    if (!constraint.validated) {
      constraint.validated = true;
      _validated.push_back(constraint.oid);
    }
  }

  void Take(const Info::SetTriggerFiring& set) {
    bool found = set.trigger.empty();
    _draft.View().ForEachIn(
      _before.header.oid, NameSet::Triggers,
      [&](std::string_view name, const sdb::catalog::ObjectPtr& trigger) {
        if (!set.trigger.empty() && name != set.trigger) {
          return;
        }
        found = true;
        auto definition =
          std::make_shared<TriggerDefinition>(trigger->As<TriggerDefinition>());
        definition->firing = set.firing;
        _triggers.insert_or_assign(trigger->header.oid, std::move(definition));
      });
    if (!found) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("trigger \"", set.trigger, "\" for table \"",
                              _before.header.name, "\" does not exist"));
    }
  }

  void Take(const Info::SetCompression& set) {
    auto& column = ColumnToChange(set.column);
    if (column.content == Column::Content::Virtual) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("cannot SET COMPRESSION for generated column \"",
                              column.name, "\""));
    }
    column.compression = set.compression;
    column.compression_level = set.level;
    sdb::catalog::CheckCodec(column.name, column.type, column.compression,
                             column.compression_level);
  }

  void Take(const Info::SetOptions& set) {
    for (const auto& [name, value] :
         EvaluateOptions(_binder, set.options, "table option")) {
      sdb::catalog::SetTableOption(_context, Definition().options, name, value);
    }
  }

  void Take(const Info::ResetOptions& reset) {
    for (const auto& name : reset.names) {
      sdb::catalog::ResetTableOption(_context, Definition().options, name);
    }
  }

  template<typename Unsupported>
  void Take(const Unsupported& change) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(NameOf(change), " is not supported"));
  }

  void MakeSequences(const RunScope* scope) {
    if (_table.sequences.empty()) {
      return;
    }
    Change change{_context, scope};
    for (auto& sequence : _table.sequences) {
      change.Put(std::move(sequence));
    }
    std::move(change).Apply();
  }

  void Renew(Constraint& constraint) {
    const auto oid = _table.NewOid();
    _renewed.emplace(constraint.oid, oid);
    constraint.oid = oid;
  }

  void RenewKeys() {
    if (_conversions.empty()) {
      return;
    }
    auto& constraints = Definition().constraints;
    for (auto& constraint : constraints) {
      if ((constraint.IsKey() ||
           constraint.type == Constraint::Type::Foreign) &&
          IsOld(constraint.oid) && IsTouched(constraint)) {
        Renew(constraint);
      }
    }
    for (auto& constraint : constraints) {
      if (const auto it = _renewed.find(constraint.referenced_key);
          it != _renewed.end()) {
        constraint.referenced_key = it->second;
        if (IsOld(constraint.oid)) {
          Renew(constraint);
        }
      }
      if (constraint.type == Constraint::Type::Foreign) {
        const auto parent = constraint.referenced_table;
        const auto& view = _draft.View();
        CheckReferencedTypes(view, _table.Table(), constraint,
                             parent == _before.header.oid
                               ? Definition()
                               : view.Get(parent).As<TableDefinition>());
      }
    }
  }

  void ConvertIndexes() {
    if (_conversions.empty() && _naming_type.empty()) {
      return;
    }
    const auto oid = _before.header.oid;
    _draft.View().VersionOf(oid).ForEachIndex(oid, [&](const Object& index) {
      const auto& definition = index.As<IndexDefinition>();
      const auto reads = [&](Oid column,
                             const sdb::catalog::StoredExpression& expression) {
        return absl::c_any_of(_conversions, [&](const Conversion& conversion) {
          return conversion.column == column ||
                 (expression &&
                  sdb::catalog::Reads(*expression, conversion.column));
        });
      };
      if (absl::c_binary_search(_naming_type, index.header.oid) ||
          reads(0, definition.predicate) ||
          absl::c_any_of(definition.keys,
                         [&](const sdb::catalog::IndexKey& key) {
                           return reads(key.column, key.expression);
                         }) ||
          absl::c_any_of(definition.included,
                         [&](const sdb::catalog::IncludedColumn& included) {
                           return reads(included.column, included.expression);
                         })) {
        auto after = std::make_shared<IndexDefinition>(definition);
        sdb::catalog::BindUser(_draft.Names(), index, Refusal(), [&] {
          after->form =
            sdb::connector::MakeIndexForm(_draft, _table.Table(), *after);
        });
        _indexes.push_back({index.header, std::move(after), index.running});
      }
    });
  }

  std::vector<Child> DetachChildren(const RunScope* scope) {
    std::vector<Child> children;
    if (_renewed.empty()) {
      return children;
    }
    const auto oid = _before.header.oid;
    Change change{_context, scope};
    change.View().VersionOf(oid).ForEachReference(
      oid, Kind::Table, [&](const sdb::catalog::ReferenceKey& key) {
        if (key.object == oid ||
            (!children.empty() && children.back().table == key.object)) {
          return;
        }
        if (auto child = Detach(change, key.object, [&](const auto& each) {
              return _renewed.contains(each.referenced_key);
            })) {
          children.push_back(*std::move(child));
        }
      });
    std::move(change).Apply();
    return children;
  }

  std::unique_ptr<Expression> ValueOfRows(const Column& column,
                                          const ParsedExpression* own) {
    const auto stored = FindDefault(_draft.View(), _before, column.type, own);
    const bool is_domain = column.type.IsDomain();
    if (!stored.value || IsNull(*stored.value)) {
      return is_domain
               ? BoundCastExpression::AddCastToType(
                   _binder, std::make_unique<BoundConstantExpression>(Value{}),
                   column.type)
               : nullptr;
    }
    const auto binder = BinderToRun(_context, _binder.GetRunScope().get());
    auto bound =
      binder->BindDefault(*stored.holder, *stored.value, column.type);
    if (is_domain || !bound->IsFoldable()) {
      return bound;
    }
    auto constant = ExpressionExecutor::EvaluateScalar(_context, *bound, true);
    if (constant.IsNull()) {
      return nullptr;
    }
    _never_null.push_back(column.oid);
    return std::make_unique<BoundConstantExpression>(std::move(constant));
  }

  bool Rewrite(const Object& after) {
    std::vector<sdb::connector::NewColumn> columns;
    sdb::search::LayoutChange change{
      .table =
        std::static_pointer_cast<const TableDefinition>(after.definition),
    };
    const auto add = [&](const Column& column,
                         std::unique_ptr<Expression> value) {
      columns.emplace_back(column.storage, std::move(value));
      change.filled.push_back(column.storage);
    };
    for (const auto& [oid, value] : _conversions) {
      const auto& column = *ColumnOf(Definition(), oid);
      add(column,
          RowBinder::BindOfRow(_context, _binder.GetRunScope().get(), _before,
                               *value, column.type, RowBinder::kTransform));
    }
    for (const auto& added : _added) {
      const auto& column = *ColumnOf(Definition(), added.column);
      if (auto value = ValueOfRows(column, added.value.get())) {
        add(column, std::move(value));
      }
    }
    change.indexes.reserve(_indexes.size());
    for (const auto& index : _indexes) {
      change.indexes.push_back(std::make_shared<const Object>(index));
    }
    const bool has_keys =
      absl::c_any_of(Definition().constraints, [&](const Constraint& each) {
        return (each.IsKey() || each.type == Constraint::Type::Foreign) &&
               !IsOld(each.oid);
      });
    if (columns.empty() && change.indexes.empty() && !has_keys) {
      return false;
    }
    sdb::connector::RewriteTable(_context, _before, change, columns);
    return true;
  }

  void Verify(const Object& after, bool claimed) {
    auto& transaction = sdb::ConnectionContext::Get(_context).Transaction();
    std::vector<Oid> keys;
    for (const auto& constraint : Definition().constraints) {
      if (!IsOld(constraint.oid)
            ? constraint.IsKey() || constraint.type == Constraint::Type::Foreign
            : constraint.type == Constraint::Type::Foreign &&
                absl::c_linear_search(_validated, constraint.oid)) {
        keys.push_back(constraint.oid);
      }
    }
    VerifyKeys(_context, after, keys);
    for (const auto& index : _indexes) {
      if (index.As<IndexDefinition>().form->unique) {
        transaction.Writes().VerifyUniqueKey(
          _context, after, sdb::search::UniqueKeyOf(after, index));
      }
    }
    auto rules = RulesToVerify();
    if (rules.empty()) {
      return;
    }
    for (const auto& constraint : Definition().constraints) {
      if (constraint.check && absl::c_linear_search(rules, constraint.oid)) {
        static_cast<void>(BindCheck(_binder, after, constraint));
      }
    }
    if (!claimed) {
      transaction.ClaimLayout(
        _before, {.table = std::static_pointer_cast<const TableDefinition>(
                    after.definition)});
    }
    transaction.Writes().VerifyRules(_context, after, std::move(rules), false);
  }

  Binder& _binder;
  ClientContext& _context;
  Change& _draft;
  const Object& _before;
  TableBuilder _table;
  std::vector<Conversion> _conversions;
  std::vector<AddedColumn> _added;
  std::vector<Oid> _never_null;
  std::vector<Oid> _validated;
  std::vector<const ParsedConstraint*> _constraints;
  RenewedOids _renewed;
  std::vector<Object> _indexes;
  irs::containers::FlatHashMap<Oid, std::shared_ptr<const TriggerDefinition>>
    _triggers;
  std::vector<std::pair<Oid, SequenceChange>> _sequences;
  std::vector<std::string> _notices;
  std::string _retyped;
  std::span<const Oid> _naming_type;
};

struct ViolationState final : GlobalSinkState {
  std::atomic<bool> found{false};
};

class AddRules final : public Command {
 public:
  AddRules(const Object& before, Object after, std::vector<Oid> rules,
           std::shared_ptr<const RunScope> scope)
    : _before{before.definition},
      _after{std::move(after)},
      _rules{std::move(rules)},
      _scope{std::move(scope)} {}

  std::string_view Name() const noexcept final { return kAlterTable; }
  bool TakesInOrder() const noexcept final { return false; }

  std::unique_ptr<GlobalSinkState> Begin(ClientContext& context) const final {
    const auto& table =
      sdb::ConnectionContext::Get(context).View().Find(_after.header.oid);
    if (!table || table->definition != _before) {
      sdb::catalog::ThrowConcurrentUpdate(_after.header.name);
    }
    sdb::ConnectionContext::Get(context).Transaction().ClaimLayout(*table, {});
    return std::make_unique<ViolationState>();
  }

  void Take(GlobalSinkState& state, DataChunk&) const final {
    downCast<ViolationState>(state).found.store(true,
                                                std::memory_order_relaxed);
  }

  void Run(ClientContext& context, GlobalSinkState* taken) const final {
    const bool found =
      downCast<ViolationState>(*taken).found.load(std::memory_order_relaxed);
    sdb::ConnectionContext::Get(context).Transaction().Writes().VerifyRules(
      context, _after, _rules, !found);
    Change change{context, _scope.get()};
    change.Put(change.Get(_after.header.oid), _after.definition);
    std::move(change).Apply();
  }

 private:
  std::shared_ptr<const sdb::catalog::Definition> _before;
  Object _after;
  std::vector<Oid> _rules;
  std::shared_ptr<const RunScope> _scope;
};

std::unique_ptr<LogicalOperator> PlanViolations(Binder& binder,
                                                const QualifiedName& name,
                                                const Object& after,
                                                std::span<const Oid> rules) {
  BaseTableRef ref{name};
  auto rows = binder.BindTarget(ref, TableRefUse::DML_TARGET).plan;
  auto& get = downCast<LogicalGet>(*rows);
  const auto& definition = after.As<TableDefinition>();
  std::vector<column_t> stored;
  for (column_t i = 0; i != definition.columns.size(); ++i) {
    if (definition.columns[i].content != Column::Content::Virtual) {
      stored.push_back(i);
    }
  }
  const auto read = [&](column_t column) -> std::unique_ptr<Expression> {
    auto slot = get.TryGetProjectionIndex(column);
    if (!slot.IsValid()) {
      slot = get.AddColumnId(column);
    }
    return std::make_unique<BoundColumnRefExpression>(
      definition.columns[column].type, ColumnBinding{get.table_index, slot});
  };
  std::vector<std::unique_ptr<Expression>> violated;
  const auto add = [&](ExpressionType test, std::unique_ptr<Expression> of) {
    auto expression =
      std::make_unique<BoundOperatorExpression>(test, std::move(of));
    violated.push_back(std::move(expression));
  };
  for (const auto& constraint : definition.constraints) {
    if (!absl::c_linear_search(rules, constraint.oid)) {
      continue;
    }
    if (constraint.type == Constraint::Type::NotNull) {
      const auto* column = ColumnOf(definition, constraint.columns.front());
      add(ExpressionType::OPERATOR_IS_NULL,
          read(static_cast<column_t>(column - definition.columns.data())));
      continue;
    }
    auto check = BindCheck(binder, after, constraint);
    ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
      check, [&](BoundReferenceExpression& reference,
                 std::unique_ptr<Expression>& expression) {
        expression = read(stored[reference.Index()]);
      });
    add(ExpressionType::OPERATOR_NOT, std::move(check));
  }
  auto filter = std::make_unique<LogicalFilter>(
    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR,
                                       std::move(violated)),
    std::move(rows));
  auto first = std::make_unique<LogicalLimit>(BoundLimitNode::ConstantValue(1),
                                              BoundLimitNode{});
  first->children.push_back(std::move(filter));
  return first;
}

bool OnlyAddsRules(const Object& table, std::span<const Action> actions) {
  const auto is_rule = [](Constraint::Type type) {
    return type == Constraint::Type::Check || type == Constraint::Type::NotNull;
  };
  return absl::c_all_of(actions, [&](const Action& action) {
    return std::visit(
      absl::Overload{
        [&](const Info::AddConstraint& add) {
          return is_rule(add.constraint.type);
        },
        [](const Info::SetNotNull& set) { return set.not_null; },
        [&](const Info::ValidateConstraint& validate) {
          return is_rule(
            sdb::catalog::RequireConstraint(table, validate.name).type);
        },
        [](const auto&) { return false; },
      },
      action);
  });
}

BoundStatement BindAddRules(Binder& binder, const AlterTableInfo& info,
                            const Object& table) {
  const auto& scope = binder.GetRunScope();
  Change draft{binder.context, scope.get()};
  TableAlteration alteration{binder, draft, table};
  alteration.Do(info.actions);
  auto after = alteration.After();
  auto rules = alteration.RulesToVerify();
  if (rules.empty()) {
    return BindRedefine(binder, kAlterTable, table,
                        std::move(after.definition));
  }
  auto violations =
    PlanViolations(binder, info.target.object.name, after, rules);
  return BindCommand(binder,
                     std::make_unique<AddRules>(table, std::move(after),
                                                std::move(rules), scope),
                     std::move(violations));
}

template<typename Rename>
BoundStatement BindRenamePart(Binder& binder, Oid oid, const Rename& rename) {
  return BindChange(binder, kAlterTable, [oid, rename](Change& change) {
    const auto& table = change.Get(oid);
    std::string new_name{rename.new_name};
    if constexpr (std::is_same_v<Rename, Info::RenameColumn>) {
      RenameColumn(change, table,
                   sdb::catalog::RequireColumn(table, rename.column.front()),
                   std::move(new_name));
    } else {
      RenameConstraint(
        change, table,
        sdb::catalog::RequireConstraint(table, rename.name, "for table"),
        std::move(new_name));
    }
  });
}

void RenameViewColumn(const Object& view, ViewDefinition& definition,
                      const Info::RenameColumn& rename) {
  const auto& name = TopLevel(rename.column, "Renaming a field of a view");
  auto& columns = definition.columns;
  const auto find = [&](const Identifier& wanted) {
    return absl::c_find_if(
      columns, [&](const auto& column) { return column.name == wanted; });
  };
  const auto renamed = find(name);
  if (renamed == columns.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("column \"", name, "\" of relation \"", view.header.name,
              "\" does not exist"),
      ERR_HINT(sdb::catalog::CaseHint(
        columns | std::views::transform(&sdb::catalog::ViewColumn::name),
        name)));
  }
  if (find(rename.new_name) != columns.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                    ERR_MSG("column \"", rename.new_name, "\" of relation \"",
                            view.header.name, "\" already exists"));
  }
  renamed->name = rename.new_name;
  definition.names.clear();
  for (const auto& column : columns) {
    definition.names.push_back(column.name);
  }
}

BoundStatement BindAlterView(Binder& binder, const AlterTableInfo& info,
                             const Object& view) {
  auto definition = std::make_shared<ViewDefinition>(view.As<ViewDefinition>());
  for (const auto& action : info.actions) {
    std::visit(absl::Overload{
                 [&](const Info::RenameColumn& rename) {
                   RenameViewColumn(view, *definition, rename);
                 },
                 [&](const Info::SetOptions& set) {
                   for (const auto& [name, value] :
                        EvaluateOptions(binder, set.options, "view option")) {
                     definition->security_invoker =
                       ParseViewOption(name, value);
                   }
                 },
                 [&](const Info::ResetOptions& reset) {
                   absl::c_for_each(reset.names, RequireViewOption);
                   definition->security_invoker = false;
                 },
                 [&](const auto&) { ThrowCannot(action, view); },
               },
               action);
  }
  return BindRedefine(binder, kAlterView, view, std::move(definition));
}

void BindTypes(Binder& binder, AlterTableInfo& info) {
  for (auto& action : info.actions) {
    std::visit(
      absl::Overload{
        [&](Info::AddColumn& add) { binder.BindLogicalType(add.column.type); },
        [&](Info::SetColumnType& set) {
          if (set.type) {
            binder.BindLogicalType(*set.type);
          }
        },
        [](auto&) {},
      },
      action);
  }
}

}  // namespace

void ConvertRowsOfType(ClientContext& context, const RunScope* scope,
                       TypeUsers users, Oid type) {
  auto& [tables, indexes] = users;
  std::vector<Child> children;
  {
    Change change{context, scope};
    for (const auto index : indexes) {
      const auto relation = change.Get(index).header.parent;
      if (change.Get(relation).header.kind == Kind::Table) {
        tables.push_back(relation);
      }
    }
    irs::containers::SortUnique(tables);
    for (const auto table : tables) {
      const auto& definition = change.Get(table).As<TableDefinition>();
      if (auto child = Detach(change, table, [&](const Constraint& each) {
            return each.type == Constraint::Type::Foreign &&
                   absl::c_any_of(each.columns, [&](Oid column) {
                     return sdb::catalog::HoldsType(
                       ColumnOf(definition, column)->type, type);
                   });
          })) {
        children.push_back(*std::move(child));
      }
    }
    std::move(change).Apply();
  }
  RenewedOids renewed;
  for (const auto table : tables) {
    const auto binder = BinderToRun(context, scope);
    Change draft{context, scope};
    TableAlteration alteration{*binder, draft, draft.Get(table)};
    alteration.Retype(draft.Get(type), indexes);
    alteration.Apply(scope);
    renewed.insert(alteration.Renewed().begin(), alteration.Renewed().end());
  }
  Attach(context, scope, children, renewed);
}

BoundStatement BindAlterTable(Binder& binder, AlterTableInfo& info) {
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (found.server) {
    BindTypes(binder, info);
  }
  if (auto elsewhere = AlterElsewhere(binder, kAlterTable, found, info)) {
    return *std::move(elsewhere);
  }
  const auto& table = *found.object;
  const auto& first = info.actions.front();
  if (table.header.kind == Kind::View) {
    return BindAlterView(binder, info, table);
  }
  if (table.header.kind != Kind::Table) {
    ThrowCannot(first, table);
  }
  const auto oid = table.header.oid;
  if (const auto* rename = std::get_if<Info::RenameConstraint>(&first)) {
    return BindRenamePart(binder, oid, *rename);
  }
  if (const auto* rename = std::get_if<Info::RenameColumn>(&first);
      rename && rename->column.size() == 1) {
    return BindRenamePart(binder, oid, *rename);
  }
  if (OnlyAddsRules(table, info.actions)) {
    return BindAddRules(binder, info, table);
  }
  return BindRun(binder, kAlterTable,
                 [oid, actions = info.actions,
                  scope = binder.GetRunScope()](ClientContext& context) {
                   DropParts(context, scope.get(), oid, actions);
                   if (absl::c_all_of(actions, [](const Action& action) {
                         return PassOf(action) == Pass::Drop;
                       })) {
                     return;
                   }
                   const auto binder = BinderToRun(context, scope.get());
                   Change draft{context, scope.get()};
                   TableAlteration alteration{*binder, draft, draft.Get(oid)};
                   alteration.Do(actions);
                   alteration.Apply(scope.get());
                 });
}

}  // namespace duckdb
