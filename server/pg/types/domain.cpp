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

#include "pg/types/domain.h"

#include <absl/strings/str_format.h>

#include <algorithm>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/type_catalog_entry.hpp>
#include <iresearch/common/operator/cast_operators.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/function/cast/default_casts.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/constraints/bound_check_constraint.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string>
#include <utility>
#include <vector>

#include "catalog/base_catalog.h"

namespace sdb::pg {
namespace {

struct DomainCheck {
  std::string name;
  std::unique_ptr<duckdb::Expression> expression;
};

struct DomainCastData final : duckdb::BoundCastData {
  DomainCastData(duckdb::BoundCastInfo base_cast_p,
                 duckdb::LogicalType base_type_p, std::string domain_name_p,
                 bool not_null_p)
    : base_cast{std::move(base_cast_p)},
      base_type{std::move(base_type_p)},
      domain_name{std::move(domain_name_p)},
      not_null{not_null_p} {}

  std::unique_ptr<duckdb::BoundCastData> Copy() const final {
    auto result = std::make_unique<DomainCastData>(base_cast.Copy(), base_type,
                                                   domain_name, not_null);
    result->checks.reserve(checks.size());
    for (const auto& check : checks) {
      result->checks.push_back({check.name, check.expression->Copy()});
    }
    return result;
  }

  duckdb::BoundCastInfo base_cast;
  duckdb::LogicalType base_type;
  std::string domain_name;
  bool not_null;
  std::vector<DomainCheck> checks;
};

struct DomainCastState final : duckdb::FunctionLocalState {
  std::unique_ptr<duckdb::FunctionLocalState> base_state;
  std::unique_ptr<duckdb::ExpressionExecutor> executor;
};

std::unique_ptr<duckdb::FunctionLocalState> InitDomainCastState(
  duckdb::CastLocalStateParameters& parameters) {
  const auto& data = parameters.cast_data->Cast<DomainCastData>();
  auto state = std::make_unique<DomainCastState>();
  if (data.base_cast.HasInitLocalState()) {
    duckdb::CastLocalStateParameters base_parameters(
      parameters, data.base_cast.GetCastData());
    state->base_state = data.base_cast.InitLocalState(base_parameters);
  }
  if (!data.checks.empty()) {
    if (!parameters.context) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("the CHECK constraints of domain ",
                              data.domain_name, " need a client context"));
    }
    state->executor =
      std::make_unique<duckdb::ExpressionExecutor>(*parameters.context);
    for (const auto& check : data.checks) {
      state->executor->AddExpression(*check.expression);
    }
  }
  return state;
}

void Reject(duckdb::CastParameters& parameters, int sqlstate,
            const std::string& message) {
  if (!parameters.error_message) {
    THROW_SQL_ERROR(ERR_CODE(sqlstate), ERR_MSG(message));
  }
  duckdb::HandleCastError::AssignError(message, parameters);
}

bool HasNull(const duckdb::Vector& values, duckdb::idx_t count) {
  const auto validity = values.Validity();
  if (!validity.CanHaveNull()) {
    return false;
  }
  for (duckdb::idx_t row = 0; row < count; ++row) {
    if (!validity.IsValid(row)) {
      return true;
    }
  }
  return false;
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
    chunk.InitializeEmpty(std::vector<duckdb::LogicalType>{data.base_type});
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
      duckdb::Vector result(duckdb::LogicalType::INTEGER, size);
      executor.ExecuteExpression(check, result);
      auto row = offset;
      for (auto entry : result.Values<int32_t>()) {
        if (entry.IsValid() && entry.GetValue() == 0) {
          Reject(parameters, ERRCODE_CHECK_VIOLATION,
                 absl::StrFormat(
                   "value for domain %s violates check constraint \"%s\"",
                   data.domain_name, data.checks[check].name));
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
  const auto& data = parameters.cast_data->Cast<DomainCastData>();
  auto& state = parameters.local_state->Cast<DomainCastState>();

  duckdb::CastParameters base_parameters(
    parameters, data.base_cast.GetCastData(), state.base_state.get());
  duckdb::Vector value(data.base_type, count);
  bool converted = data.base_cast.Cast(source, value, count, base_parameters);

  if (data.not_null && HasNull(value, count)) {
    Reject(parameters, ERRCODE_NOT_NULL_VIOLATION,
           absl::StrFormat("domain %s does not allow null values",
                           data.domain_name));
    converted = false;
  }
  const auto rejected =
    data.checks.empty()
      ? std::vector<duckdb::idx_t>{}
      : CheckValues(data, *state.executor, value, count, parameters);
  if (rejected.empty()) {
    result.Reinterpret(value);
    return converted;
  }
  duckdb::Vector copy(data.base_type, count);
  duckdb::VectorOperations::Copy(value, copy, count, 0, 0);
  for (const auto row : rejected) {
    duckdb::FlatVector::SetNull(copy, row, true);
  }
  result.Reinterpret(copy);
  return false;
}

void CollectConstraints(duckdb::ClientContext& context,
                        duckdb::TypeCatalogEntry& domain,
                        const duckdb::LogicalType& base_type, bool& not_null,
                        std::vector<DomainCheck>& checks) {
  if (const auto oid = domain.domain_info->base_domain_oid) {
    auto& catalog = domain.ParentCatalog().Cast<catalog::BaseCatalog>();
    auto base = catalog.FindIn<duckdb::TypeCatalogEntry>(
      catalog.GetCatalogTransaction(context), oid);
    SDB_ASSERT(base && base->IsDomain());
    CollectConstraints(context, *base, base_type, not_null, checks);
  }
  for (auto& constraint : duckdb::Binder::BindDomainConstraints(
         context, domain.ParentSchema(context), domain.name,
         *domain.domain_info, base_type)) {
    if (constraint->type == duckdb::ConstraintType::NOT_NULL) {
      not_null = true;
    } else if (constraint->type == duckdb::ConstraintType::CHECK) {
      auto& check = constraint->Cast<duckdb::BoundCheckConstraint>();
      checks.push_back(
        {check.source.constraint_name, std::move(check.expression)});
    }
  }
}

duckdb::BoundCastInfo Reinterpreting(duckdb::BoundCastInfo cast) {
  if (cast.IsNopCast()) {
    return duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast};
  }
  return cast;
}

duckdb::BoundCastInfo BindDomainCast(duckdb::BindCastInput& input,
                                     const duckdb::LogicalType& source,
                                     const duckdb::LogicalType& target) {
  if (!duckdb::TypeCatalogEntry::IsDomain(target)) {
    if (!duckdb::TypeCatalogEntry::IsDomain(source)) {
      return duckdb::BoundCastInfo{nullptr};
    }
    return Reinterpreting(input.GetCastFunction(
      duckdb::TypeCatalogEntry::WithoutDomain(source), target));
  }
  if (!input.context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("the cast to domain type ", target.ToString(),
                            " needs a client context"));
  }
  auto& context = *input.context;
  auto domain = duckdb::TypeCatalogEntry::TryGetDomain(context, target);
  if (!domain) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("the domain of type ", target.ToString(), " is not found"));
  }
  auto base_type = duckdb::TypeCatalogEntry::WithoutDomain(target);
  bool not_null = false;
  std::vector<DomainCheck> checks;
  CollectConstraints(context, *domain, base_type, not_null, checks);

  auto base_cast = input.GetCastFunction(source, base_type);
  if (!not_null && checks.empty()) {
    return Reinterpreting(std::move(base_cast));
  }
  auto data = std::make_unique<DomainCastData>(
    std::move(base_cast), std::move(base_type),
    domain->name.GetIdentifierName(), not_null);
  data->checks = std::move(checks);
  return duckdb::BoundCastInfo{DomainCast, std::move(data),
                               InitDomainCastState};
}

bool CombinesAsBase(const duckdb::LogicalType& left,
                    const duckdb::LogicalType& right) {
  return (duckdb::TypeCatalogEntry::IsDomain(left) ||
          duckdb::TypeCatalogEntry::IsDomain(right)) &&
         left != right;
}

bool CombineAsBase(duckdb::LogicalTypeResolver& resolver,
                   const duckdb::LogicalType& left,
                   const duckdb::LogicalType& right,
                   duckdb::LogicalType& result) {
  return resolver.Operation(duckdb::TypeCatalogEntry::WithoutDomain(left),
                            duckdb::TypeCatalogEntry::WithoutDomain(right),
                            result);
}

}  // namespace

void RegisterDomain(duckdb::CastFunctionSet& casts) {
  casts.RegisterBindCastFunction(BindDomainCast);
  casts.RegisterCombineTypesRule(duckdb::CombineTypesRule{
    .matches = CombinesAsBase, .function = CombineAsBase});
}

}  // namespace sdb::pg
