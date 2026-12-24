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
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/parser/parsed_data/alter_object_info.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Constraint;
using sdb::catalog::Domain;
using sdb::catalog::DomainCheck;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::TypeDefinition;

namespace {

constexpr std::string_view kCreateType = "CREATE_TYPE";
constexpr std::string_view kAlterDomain = "ALTER_DOMAIN";

Oid ConstraintNamed(const Domain& domain, std::string_view name) {
  if (domain.not_null && domain.not_null_name == name) {
    return domain.not_null_oid;
  }
  const auto it = absl::c_find_if(domain.checks, [&](const DomainCheck& check) {
    return check.name == name;
  });
  return it == domain.checks.end() ? 0 : it->oid;
}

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
    .name = std::move(name),
    .expression = StoreTree(binder,
                            {.place = StoredPlace::DomainCheck,
                             .holder = type,
                             .target = LogicalType::BOOLEAN},
                            *parsed.check, session_object)
                    .tree,
    .validated = parsed.validated,
  });
}

sdb::catalog::StoredExpression StoreDefault(Binder& binder, const Object& type,
                                            const ParsedExpression& value,
                                            const Object*& session_object) {
  return StoreTree(binder,
                   {.place = StoredPlace::DomainDefault,
                    .holder = type,
                    .target =
                      type.As<TypeDefinition>().type.WithoutDomain()},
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

struct EnumLabels final : GlobalSinkState {
  irs::containers::NodeHashSet<std::string> seen;
  std::vector<std::string_view> labels;
};

class CreateEnum final : public Command {
 public:
  CreateEnum(sdb::catalog::NewObject created,
             std::shared_ptr<const sdb::catalog::RunScope> scope)
    : _created{std::move(created)}, _scope{std::move(scope)} {}

  std::string_view Name() const noexcept final { return kCreateType; }

  std::unique_ptr<GlobalSinkState> Begin(ClientContext&) const final {
    return std::make_unique<EnumLabels>();
  }

  void Take(GlobalSinkState& state, DataChunk& chunk) const final {
    auto& taken = irs::utils::downCast<EnumLabels>(state);
    UnifiedVectorFormat format;
    chunk.data[0].ToUnifiedFormat(format);
    const auto* values = UnifiedVectorFormat::GetData<string_t>(format);
    for (idx_t i = 0; i != chunk.size(); ++i) {
      const auto row = format.sel->get_index(i);
      if (!format.validity.RowIsValid(row)) {
        continue;
      }
      if (const auto [it, added] = taken.seen.emplace(values[row].AsView());
          added) {
        taken.labels.push_back(*it);
      }
    }
    if (taken.labels.size() > std::numeric_limits<uint32_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("an ENUM can have at most ",
                              std::numeric_limits<uint32_t>::max(),
                              " labels"));
    }
  }

  void Run(ClientContext& context, GlobalSinkState* taken) const final {
    auto created = _created;
    auto definition = std::make_shared<TypeDefinition>(
      created.object.As<TypeDefinition>());
    definition->type =
      EnumOf(irs::utils::downCast<EnumLabels>(*taken).labels);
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
  auto projection = std::make_unique<LogicalProjection>(
    binder.GenerateTableIndex(), std::move(labels));
  projection->children.push_back(std::move(query.plan));
  return projection;
}

}  // namespace

BoundStatement BindCreateType(Binder& binder, CreateTypeInfo& info) {
  auto place = WhereToCreate(binder, info);
  if (place.in.server) {
    return SendCreate(binder, kCreateType, info, place);
  }
  if (auto skipped =
        SkipExisting(binder, kCreateType, info, place.in.schema)) {
    return *std::move(skipped);
  }
  const auto type =
    info.values ? LogicalType::VARCHAR
                : BindStoredType(binder, info.type, place.session_object);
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
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                          ERR_MSG(missing));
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
        name = std::string{rename.new_name};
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
