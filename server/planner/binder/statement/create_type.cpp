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

#include <limits>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/parser/info/alter_object.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/binder/statement/label_command.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/index/form.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Column;
using sdb::catalog::Constraint;
using sdb::catalog::Domain;
using sdb::catalog::DomainCheck;
using sdb::catalog::HoldsType;
using sdb::catalog::IndexDefinition;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::TableDefinition;
using sdb::catalog::TypeChange;
using sdb::catalog::TypeDefinition;

namespace {

constexpr std::string_view kCreateType = "CREATE_TYPE";
constexpr std::string_view kAlterDomain = "ALTER_DOMAIN";
constexpr std::string_view kAlterType = "ALTER_TYPE";

[[noreturn]] void ThrowConstraintExists(const Object& type,
                                        std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                  ERR_MSG("constraint \"", name, "\" for domain \"",
                          type.header.name, "\" already exists"));
}

std::string MissingConstraint(const Object& type, std::string_view name) {
  return absl::StrCat("constraint \"", name, "\" of domain \"",
                      type.header.name, "\" does not exist");
}

std::string NameFor(const Object& type, const Domain& domain,
                    const ParsedConstraint& parsed) {
  if (!parsed.name.empty()) {
    if (ConstraintNamed(domain, parsed.name) != 0) {
      ThrowConstraintExists(type, parsed.name);
    }
    return std::string{parsed.name};
  }
  const auto stem = absl::StrCat(
    type.header.name,
    parsed.type == Constraint::Type::Check ? "_check" : "_not_null");
  auto name = stem;
  for (uint32_t i = 1; ConstraintNamed(domain, name) != 0; ++i) {
    name = absl::StrCat(stem, i);
  }
  return name;
}

void AddConstraint(Binder& binder, const Object& type, Domain& domain, Oid oid,
                   const ParsedConstraint& parsed,
                   const Object*& session_object) {
  auto name = NameFor(type, domain, parsed);
  if (parsed.type == Constraint::Type::NotNull) {
    domain.not_null = true;
    domain.not_null_oid = oid;
    domain.not_null_name = std::move(name);
    return;
  }
  domain.checks.push_back({
    .oid = oid,
    .validated = parsed.validated,
    .name = std::move(name),
    .expression =
      StoreTree(binder, {.place = StoredPlace::DomainCheck, .holder = type},
                *parsed.check, session_object)
        .tree,
  });
}

sdb::catalog::StoredExpression StoreDefault(Binder& binder, const Object& type,
                                            const ParsedExpression& value,
                                            const Object*& session_object) {
  return StoreTree(binder,
                   {.place = StoredPlace::DomainDefault,
                    .holder = type,
                    .target = type.As<TypeDefinition>().type.Base(),
                    .name = type.header.name},
                   value, session_object)
    .tree;
}

Object MakeType(Binder& binder, const CreateTypeInfo& info, LogicalType type,
                NewPlace& place) {
  const Change change{binder.context, binder.GetRunScope().get()};
  const auto new_oid = [&] { return change.NewOid(place.in.temporary); };
  auto definition = std::make_shared<TypeDefinition>();
  definition->type = std::move(type);
  definition->array_type = new_oid();
  Object object{
    .header = NewHeader(change, Kind::Type, new_oid(), place.in.schema,
                        std::string{info.name.name}),
    .definition = definition,
  };
  const auto& base = definition->type;
  if (!info.domain) {
    if (base.IsDomain()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("type ", info.name.name,
                              " cannot be defined as a domain, use CREATE "
                              "DOMAIN instead"));
    }
    return object;
  }
  auto& domain = definition->domain.emplace();
  if (info.domain->default_value) {
    domain.default_value = StoreDefault(
      binder, object, *info.domain->default_value, place.session_object);
  } else if (base.IsDomain()) {
    domain.default_value =
      binder.View().Get(base.Oid()).As<TypeDefinition>().domain->default_value;
  }
  for (const auto& constraint : info.domain->constraints) {
    AddConstraint(binder, object, domain, new_oid(), constraint,
                  place.session_object);
  }
  return object;
}

std::string LabelExists(std::string_view label) {
  return absl::StrCat("enum label \"", label, "\" already exists");
}

class ChangedLabels final {
 public:
  explicit ChangedLabels(const LogicalType& type) {
    _labels.reserve(EnumType::GetSize(type) + 1);
    for (const auto label :
         EnumType::GetValuesInsertOrder(type).Values<string_t>()) {
      _labels.push_back(label.GetValue().AsView());
    }
  }

  bool Has(std::string_view label) const {
    return absl::c_linear_search(_labels, label);
  }

  void Do(const AlterEnumInfo::AddValue& add) {
    RequireNew(add.value);
    auto place = _labels.end();
    if (const auto& neighbor = add.neighbor) {
      place = Find(neighbor->value) +
              (neighbor->place == AlterEnumInfo::Place::After);
    }
    _in_the_middle = place != _labels.end();
    _labels.insert(place, add.value);
  }

  void Do(const AlterEnumInfo::RenameValue& rename) {
    const auto label = Find(rename.value);
    RequireNew(rename.new_value);
    *label = rename.new_value;
  }

  bool InTheMiddle() const { return _in_the_middle; }
  LogicalType Type() const { return LogicalType::ENUM(_labels); }

 private:
  std::vector<std::string_view>::iterator Find(std::string_view label) {
    const auto it = absl::c_find(_labels, label);
    if (it == _labels.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("\"", label, "\" is not an existing enum label"));
    }
    return it;
  }

  void RequireNew(std::string_view label) const {
    if (Has(label)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                      ERR_MSG(LabelExists(label)));
    }
  }

  std::vector<std::string_view> _labels;
  bool _in_the_middle = false;
};

bool ComputesFrom(const Expression& bound, Oid type) {
  bool computes = false;
  if (bound.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
      !BoundComparisonExpression::IsComparison(bound) &&
      !HoldsType(bound.GetReturnType(), type)) {
    ExpressionIterator::EnumerateChildren(bound, [&](const Expression& child) {
      computes = computes || HoldsType(child.GetReturnType(), type);
    });
  }
  ExpressionIterator::EnumerateChildren(bound, [&](const Expression& child) {
    computes = computes || ComputesFrom(child, type);
  });
  return computes;
}

void RequireNoStoredValues(ClientContext& context, const Change& change,
                           const Object& type, const Object& table,
                           bool has_new_indexes) {
  const auto require = [&](const sdb::catalog::StoredExpression& expression,
                           const auto& clause, std::string_view holder) {
    if (expression &&
        ComputesFrom(*RowBinder::BindUnchecked(context, table, *expression,
                                               LogicalType::ANY, clause),
                     type.header.oid)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot alter type \"", type.header.name, "\" because ", holder,
                " of table \"", table.header.name,
                "\" stores what it computed from its values"));
    }
  };
  for (const auto& column : table.As<TableDefinition>().columns) {
    if (column.content == Column::Content::Stored) {
      require(column.value, RowBinder::kGenerated,
              absl::StrCat("column \"", column.name, "\""));
    }
  }
  if (has_new_indexes) {
    return;
  }
  const auto oid = table.header.oid;
  change.View().VersionOf(oid).ForEachIndex(oid, [&](const Object& index) {
    const auto& definition = index.As<IndexDefinition>();
    const auto holder = absl::StrCat("index \"", index.header.name, "\"");
    require(definition.predicate, RowBinder::kIndex, holder);
    for (const auto& key : definition.keys) {
      require(key.expression, RowBinder::kIndex, holder);
    }
    for (const auto& included : definition.included) {
      require(included.expression, RowBinder::kIndex, holder);
    }
  });
}

void FollowLabels(ClientContext& context, const sdb::catalog::RunScope* scope,
                  std::span<const Oid> indexes, Oid type) {
  Change change{context, scope};
  const auto now = TypeOf(change.Get(type));
  for (const auto oid : indexes) {
    const auto& index = change.Get(oid);
    const auto& before = index.As<IndexDefinition>();
    if (auto form = sdb::connector::WithLabelsOf(context, *before.form, now)) {
      auto after = std::make_shared<IndexDefinition>(before);
      after->form = std::move(form);
      change.Put(index, std::move(after));
    }
  }
  std::move(change).Apply();
}

class CreateEnum final : public LabelCommand {
 public:
  CreateEnum(sdb::catalog::NewObject created,
             std::shared_ptr<const sdb::catalog::RunScope> scope)
    : _created{std::move(created)}, _scope{std::move(scope)} {}

  std::string_view Name() const noexcept final { return kCreateType; }

  void Run(ClientContext& context, GlobalSinkState* taken) const final {
    const auto labels = LabelsOf(*taken);
    if (labels.size() > std::numeric_limits<uint32_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("an ENUM can have at most ",
                              std::numeric_limits<uint32_t>::max(), " labels"));
    }
    auto created = _created;
    auto definition =
      std::make_shared<TypeDefinition>(created.object.As<TypeDefinition>());
    definition->type = LogicalType::ENUM(labels);
    created.object.definition = std::move(definition);
    Change change{context, _scope.get()};
    Create(change, std::move(created));
    std::move(change).Apply();
  }

 private:
  sdb::catalog::NewObject _created;
  std::shared_ptr<const sdb::catalog::RunScope> _scope;
};

std::unique_ptr<LogicalOperator> PlanLabels(Binder& binder,
                                            const QueryNode& values) {
  auto query = binder.Bind(*values.Copy());
  if (query.types.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("The query must return a single column"));
  }
  const auto& type = query.types.front();
  if (type == LogicalType::VARCHAR) {
    return std::move(query.plan);
  }
  std::vector<std::unique_ptr<Expression>> labels;
  labels.push_back(BoundCastExpression::AddCastToType(
    binder,
    std::make_unique<BoundColumnRefExpression>(
      type, query.plan->GetColumnBindings().front()),
    LogicalType::VARCHAR));
  return std::make_unique<LogicalProjection>(
    binder.GenerateTableIndex(), std::move(labels), std::move(query.plan));
}

}  // namespace

BoundStatement BindCreateType(Binder& binder, CreateTypeInfo& info) {
  auto place = WhereToCreate(binder, info);
  if (place.in.server) {
    binder.BindLogicalType(info.type);
  }
  if (auto done = SendOrSkip(binder, kCreateType, info, place)) {
    return *std::move(done);
  }
  const auto type =
    info.values ? LogicalType::VARCHAR
                : BindStoredType(*BinderOfTypesIn(binder, place.in.schema),
                                 info.type, place.session_object);
  auto created =
    MakeIn(binder, place, info.domain ? "domain" : "type", info.name.name,
           [&] { return MakeType(binder, info, type, place); });
  sdb::catalog::NewObject object{
    .object = std::move(created),
    .notice = std::move(place.notice),
    .on_conflict = info.on_conflict,
  };
  if (!info.values) {
    return BindCreate(binder, kCreateType, std::move(object));
  }
  Writes(binder, object.object.header.oid);
  return BindCommand(
    binder,
    std::make_unique<CreateEnum>(std::move(object), binder.GetRunScope()),
    PlanLabels(binder, *info.values));
}

BoundStatement BindAlterEnum(Binder& binder, AlterEnumInfo& info) {
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kAlterType, found, info)) {
    return *std::move(elsewhere);
  }
  const auto& object = *found.object;
  const auto& definition = object.As<TypeDefinition>();
  if (definition.type.id() != LogicalTypeId::ENUM ||
      sdb::catalog::HasBaseType(object)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(object.header.name, " is not an enum"));
  }
  ChangedLabels labels{definition.type};
  if (const auto* add = std::get_if<AlterEnumInfo::AddValue>(&info.action);
      add && add->if_not_exists && labels.Has(add->value)) {
    return BindNotice(binder, kAlterType,
                      absl::StrCat(LabelExists(add->value), ", skipping"));
  }
  std::visit([&](const auto& action) { labels.Do(action); }, info.action);
  auto after = std::make_shared<TypeDefinition>(definition);
  const auto type = labels.Type();
  const bool converts = labels.InTheMiddle() ||
                        type.InternalType() != definition.type.InternalType();
  after->type =
    EnumType::WithLayout(type, EnumType::GetLayout(definition.type) + converts);
  return BindRun(
    binder, kAlterType,
    [oid = object.header.oid, before = object.definition,
     after = std::shared_ptr<const TypeDefinition>{std::move(after)},
     action = info.action, converts,
     scope = binder.GetRunScope()](ClientContext& context) {
      Change change{context, scope.get()};
      const auto type = change.Get(oid);
      if (type.definition != before) {
        sdb::catalog::ThrowConcurrentUpdate(type.header.name);
      }
      const auto users = change.PutLabels(
        type, after, converts ? TypeChange::Positions : TypeChange::Labels);
      const auto* rename = std::get_if<AlterEnumInfo::RenameValue>(&action);
      if (rename) {
        change.Relabel({oid, rename->value, rename->new_value});
      }
      if (converts || rename) {
        for (const auto table : users.tables) {
          RequireNoStoredValues(context, change, type,
                                *change.View().Find(table), converts);
        }
      }
      std::move(change).Apply();
      if (converts) {
        ConvertRowsOfType(context, scope.get(), users.tables, oid);
      } else {
        FollowLabels(context, scope.get(), users.indexes, oid);
      }
    });
}

BoundStatement BindAlterDomain(Binder& binder, AlterDomainInfo& info) {
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (!found.object) {
    return BindNotice(binder, kAlterDomain, std::move(found.missing));
  }
  const auto& object = *found.object;
  const auto oid = object.header.oid;
  auto after = std::make_shared<TypeDefinition>(object.As<TypeDefinition>());
  auto& domain = *after->domain;
  const Object* session_object = nullptr;
  using Finished = std::optional<BoundStatement>;
  auto finished = std::visit(
    absl::Overload{
      [&](const AlterDomainInfo::SetDefault& set) -> Finished {
        if (!set.value) {
          return BindDropPart(binder, kAlterDomain, object, oid, true);
        }
        domain.default_value =
          StoreDefault(binder, object, *set.value, session_object);
        return std::nullopt;
      },
      [&](const AlterDomainInfo::DropNotNull&) -> Finished {
        if (!domain.not_null) {
          return BindChange(binder, kAlterDomain, [](Change&) {});
        }
        return BindDropPart(binder, kAlterDomain, object, domain.not_null_oid);
      },
      [&](const AlterDomainInfo::AddConstraint& add) -> Finished {
        const Change change{binder.context, binder.GetRunScope().get()};
        AddConstraint(binder, object, domain,
                      change.NewOid(sdb::catalog::IsSession(oid)),
                      add.constraint, session_object);
        return std::nullopt;
      },
      [&](const AlterDomainInfo::DropConstraint& drop) -> Finished {
        if (const auto part = ConstraintNamed(domain, drop.name)) {
          return BindDropPart(binder, kAlterDomain, object, part);
        }
        const auto missing = MissingConstraint(object, drop.name);
        if (!drop.if_exists) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG(missing));
        }
        return BindNotice(binder, kAlterDomain,
                          absl::StrCat(missing, ", skipping"));
      },
      [&](const AlterDomainInfo::RenameConstraint& rename) -> Finished {
        const auto part = ConstraintNamed(domain, rename.name);
        if (part == 0) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                          ERR_MSG(MissingConstraint(object, rename.name)));
        }
        if (ConstraintNamed(domain, rename.new_name) != 0) {
          ThrowConstraintExists(object, rename.new_name);
        }
        auto& name =
          part == domain.not_null_oid
            ? domain.not_null_name
            : absl::c_find_if(domain.checks, [&](const DomainCheck& check) {
                return check.oid == part;
              })->name;
        name = rename.new_name;
        return std::nullopt;
      },
    },
    info.action);
  if (finished) {
    return *std::move(finished);
  }
  if (session_object && !sdb::catalog::IsSession(oid)) {
    ThrowUsesTemporary(binder, *session_object,
                       absl::StrCat("domain \"", object.header.name, "\""));
  }
  return BindRedefine(binder, kAlterDomain, object, std::move(after));
}

}  // namespace duckdb
