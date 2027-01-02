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

#include "server/function/types/domain.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/types/cast.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::pg {
namespace {

struct DomainCheck {
  std::string name;
  std::unique_ptr<duckdb::Expression> expression;
};

struct DomainCastData final : duckdb::BoundCastData {
  DomainCastData(duckdb::BoundCastInfo base_cast, duckdb::LogicalType base_type,
                 std::string domain)
    : base_cast{std::move(base_cast)},
      base_type{std::move(base_type)},
      domain{std::move(domain)} {}

  std::unique_ptr<duckdb::BoundCastData> Copy() const final {
    auto copy =
      std::make_unique<DomainCastData>(base_cast.Copy(), base_type, domain);
    copy->not_null = not_null;
    copy->checks.reserve(checks.size());
    for (const auto& [name, expression] : checks) {
      copy->checks.emplace_back(name, expression->Copy());
    }
    return copy;
  }

  duckdb::BoundCastInfo base_cast;
  duckdb::LogicalType base_type;
  std::string domain;
  std::vector<DomainCheck> checks;
  bool not_null = false;
};

struct DomainCastState final : duckdb::FunctionLocalState {
  std::unique_ptr<duckdb::FunctionLocalState> base;
  std::unique_ptr<duckdb::ExpressionExecutor> executor;
};

std::unique_ptr<duckdb::FunctionLocalState> InitDomainCast(
  duckdb::CastLocalStateParameters& parameters) {
  const auto& data =
    irs::utils::downCast<DomainCastData>(*parameters.cast_data);
  auto state = std::make_unique<DomainCastState>();
  state->base = data.base_cast.InitChildState(parameters);
  if (!data.checks.empty()) {
    state->executor =
      std::make_unique<duckdb::ExpressionExecutor>(*parameters.context);
    for (const auto& check : data.checks) {
      state->executor->AddExpression(*check.expression);
    }
  }
  return state;
}

void Reject(duckdb::CastParameters& parameters, int code,
            const std::string& message, std::string_view constraint = {}) {
  if (!parameters.error_message) {
    THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(message),
                    ERR_CONSTRAINT(constraint));
  }
  duckdb::HandleCastError::AssignError(message, parameters, code);
}

std::vector<duckdb::idx_t> CheckValues(const DomainCastData& data,
                                       duckdb::ExpressionExecutor& executor,
                                       const duckdb::Vector& values,
                                       duckdb::idx_t count,
                                       duckdb::CastParameters& parameters) {
  std::vector<duckdb::idx_t> rejected;
  for (duckdb::idx_t offset = 0; offset < count;
       offset += STANDARD_VECTOR_SIZE) {
    const auto size =
      std::min<duckdb::idx_t>(STANDARD_VECTOR_SIZE, count - offset);
    duckdb::DataChunk chunk;
    chunk.InitializeEmpty(std::span(&data.base_type, 1));
    if (size == count) {
      chunk.data[0].Reinterpret(values);
    } else {
      duckdb::SelectionVector window(size);
      for (duckdb::idx_t i = 0; i < size; ++i) {
        window.set_index(i, offset + i);
      }
      chunk.data[0].Reinterpret(duckdb::Vector(values, window, size));
    }
    chunk.CheckCardinality(size);
    executor.SetChunk(chunk);
    for (duckdb::idx_t check = 0; check < data.checks.size(); ++check) {
      duckdb::Vector passed{duckdb::LogicalType::BOOLEAN, size};
      executor.ExecuteExpression(check, passed);
      auto row = offset;
      for (const auto entry : passed.Values<bool>()) {
        if (entry.IsValid() && !entry.GetValue()) {
          const auto& name = data.checks[check].name;
          Reject(parameters, ERRCODE_CHECK_VIOLATION,
                 absl::StrCat("value for domain ", data.domain,
                              " violates check constraint \"", name, "\""),
                 name);
          rejected.push_back(row);
        }
        ++row;
      }
    }
  }
  return rejected;
}

bool DomainCast(duckdb::Vector& source, duckdb::Vector& result,
                duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& data =
    irs::utils::downCast<DomainCastData>(*parameters.cast_data);
  auto& state = irs::utils::downCast<DomainCastState>(*parameters.local_state);

  duckdb::CastParameters base{parameters, data.base_cast.GetCastData(),
                              state.base.get()};
  duckdb::Vector value{data.base_type, count};
  bool converted = data.base_cast.Cast(source, value, count, base);

  if (data.not_null && duckdb::VectorOperations::HasNull(value)) {
    Reject(parameters, ERRCODE_NOT_NULL_VIOLATION,
           absl::StrCat("domain ", data.domain, " does not allow null values"));
    converted = false;
  }
  const auto rejected = state.executor ? CheckValues(data, *state.executor,
                                                     value, count, parameters)
                                       : std::vector<duckdb::idx_t>{};
  if (rejected.empty()) {
    result.Reinterpret(value);
    return converted;
  }
  duckdb::Vector copy{data.base_type, count};
  duckdb::VectorOperations::Copy(value, copy, count, 0, 0);
  for (const auto row : rejected) {
    duckdb::FlatVector::SetNull(copy, row, true);
  }
  result.Reinterpret(copy);
  return false;
}

std::unique_ptr<duckdb::Expression> BindCheck(
  duckdb::ClientContext& context, const duckdb::BodyScope* statement,
  const catalog::VersionPtr& other, const catalog::Object& domain,
  const duckdb::ParsedExpression& check, const duckdb::LogicalType& value) {
  const auto binder = duckdb::BinderToRun(
    context, statement ? statement->GetRunScope().get() : nullptr);
  if (other) {
    binder->EnterCatalog(other);
  }
  binder->Enter(duckdb::RunsIn(*binder, binder->View().PlaceOf(domain)));
  binder->Scope().unchecked = statement && statement->unchecked;
  binder->bind_context.AddGenericBinding(
    binder->GenerateTableIndex(), duckdb::Identifier{"domain"},
    {duckdb::Identifier{"value"}}, {value});
  duckdb::RowBinder row{*binder, context, duckdb::RowBinder::kCheck};
  auto expression = check.Copy();
  return duckdb::BoundCastExpression::AddCastToType(
    context, row.BindOverRow(expression), duckdb::LogicalType::BOOLEAN);
}

const catalog::Object& DomainIn(duckdb::ClientContext& context,
                                const catalog::VersionPtr& other,
                                const duckdb::LogicalType& type) {
  return other ? *other->Holding(type.Oid())
               : DomainOf(ConnectionContext::Get(context).View(), type);
}

void AddConstraints(duckdb::ClientContext& context,
                    const duckdb::BodyScope* statement,
                    const catalog::VersionPtr& other,
                    const catalog::Object& object, DomainCastData& data) {
  const auto& type = object.As<catalog::TypeDefinition>();
  if (auto* uses = ConnectionContext::Get(context).Uses(); uses && !other) {
    uses->NoteObject(object);
  }
  if (type.type.IsDomain()) {
    AddConstraints(context, statement, other,
                   DomainIn(context, other, type.type), data);
  }
  data.not_null |= type.domain->not_null;
  const auto first = data.checks.size();
  data.checks.reserve(first + type.domain->checks.size());
  for (const auto& check : type.domain->checks) {
    data.checks.emplace_back(check.name,
                             BindCheck(context, statement, other, object,
                                       *check.expression, data.base_type));
  }
  std::sort(data.checks.begin() + static_cast<ptrdiff_t>(first),
            data.checks.end(),
            [](const DomainCheck& left, const DomainCheck& right) {
              return left.name < right.name;
            });
}

duckdb::LogicalType WithoutDomains(const duckdb::LogicalType& type) {
  if (type.IsDomain()) {
    return WithoutDomains(type.Base());
  }
  return type.ContainsDomain()
           ? duckdb::TypeVisitor::ReplaceChildren(type, WithoutDomains)
           : type;
}

duckdb::BoundCastInfo BindDomainCast(duckdb::BindCastInput& input,
                                     const duckdb::LogicalType& source,
                                     const duckdb::LogicalType& target) {
  if (!target.IsDomain()) {
    if (source.id() != duckdb::LogicalTypeId::VARIANT ||
        !target.ContainsDomain()) {
      return duckdb::BoundCastInfo{nullptr};
    }
    auto storage = WithoutDomains(target);
    auto check = input.GetCastFunction(storage, target);
    return irs::pg::BindStorageCast(input, source, std::move(storage),
                                    std::move(check));
  }
  if (!input.context) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("cache lookup failed for domain ", target.ToString()));
  }
  const auto& connection = ConnectionContext::Get(*input.context);
  const auto other = connection.OtherCatalogHolding(target.Oid());
  const auto& domain = DomainIn(*input.context, other, target);
  auto base = target.Base();
  auto cast = input.GetCastFunction(source, base);
  auto data = std::make_unique<DomainCastData>(std::move(cast), std::move(base),
                                               domain.header.name);
  if (connection.checks_domains) {
    AddConstraints(*input.context,
                   static_cast<const duckdb::BodyScope*>(input.scope), other,
                   domain, *data);
  }
  if (!data->not_null && data->checks.empty()) {
    return duckdb::DefaultCasts::Reinterpreting(std::move(data->base_cast));
  }
  input.parallel_unsafe |=
    absl::c_any_of(data->checks, [](const DomainCheck& check) {
      return check.expression->IsParallelUnsafe();
    });
  return {DomainCast, std::move(data), InitDomainCast};
}

}  // namespace

const catalog::Object& DomainOf(const catalog::CatalogView& view,
                                const duckdb::LogicalType& type) {
  const auto& domain = view.Find(type.Oid());
  if (!domain) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("type \"", type.ToString(), "\" does not exist"));
  }
  return *domain;
}

void RegisterDomain(duckdb::CastFunctionSet& casts) {
  casts.RegisterBindCastFunction(BindDomainCast);
}

}  // namespace sdb::pg
