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

#include <absl/algorithm/container.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/type_catalog_entry.hpp>
#include <duckdb/common/extension_type_info.hpp>
#include <duckdb/common/operator/cast_operators.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/function/cast/default_casts.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/constraints/bound_check_constraint.hpp>
#include <functional>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string>
#include <utility>
#include <vector>

namespace sdb::pg {
namespace {

bool IsDomain(const duckdb::LogicalType& type) {
  return duckdb::ExtensionTypeInfo::GetBaseOid(type).IsValid();
}

struct DomainCheck {
  std::string name;
  duckdb::unique_ptr<duckdb::Expression> expression;
};

struct DomainCastData final : duckdb::BoundCastData {
  DomainCastData(duckdb::BoundCastInfo base_cast_p,
                 duckdb::LogicalType base_type_p, std::string domain_name_p,
                 bool not_null_p)
    : base_cast{std::move(base_cast_p)},
      base_type{std::move(base_type_p)},
      domain_name{std::move(domain_name_p)},
      not_null{not_null_p} {}

  duckdb::unique_ptr<duckdb::BoundCastData> Copy() const final {
    auto result = duckdb::make_uniq<DomainCastData>(base_cast.Copy(), base_type,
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
  duckdb::unique_ptr<duckdb::FunctionLocalState> base_state;
  duckdb::unique_ptr<duckdb::ExpressionExecutor> executor;
};

duckdb::unique_ptr<duckdb::FunctionLocalState> InitDomainCastState(
  duckdb::CastLocalStateParameters& parameters) {
  const auto& data = parameters.cast_data->Cast<DomainCastData>();
  auto state = duckdb::make_uniq<DomainCastState>();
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
      duckdb::make_uniq<duckdb::ExpressionExecutor>(*parameters.context);
    for (const auto& check : data.checks) {
      state->executor->AddExpression(*check.expression);
    }
  }
  return state;
}

class DomainViolations {
 public:
  DomainViolations(duckdb::idx_t count, duckdb::CastParameters& parameters)
    : _count{count}, _parameters{parameters} {}

  template<typename Message>
  void Report(duckdb::idx_t row, int sqlstate, Message&& message) {
    if (!_parameters.error_message) {
      THROW_SQL_ERROR(ERR_CODE(sqlstate), ERR_MSG(message()));
    }
    duckdb::HandleCastError::AssignError(message(), _parameters);
    if (_rows.empty()) {
      _rows.resize(_count, false);
    }
    _rows[row] = true;
  }

  const std::vector<bool>& Rows() const { return _rows; }

 private:
  duckdb::idx_t _count;
  duckdb::CastParameters& _parameters;
  std::vector<bool> _rows;
};

void CheckNotNull(const DomainCastData& data, const duckdb::Vector& values,
                  duckdb::idx_t count, DomainViolations& violations) {
  const auto validity = values.Validity();
  if (!validity.CanHaveNull()) {
    return;
  }
  for (duckdb::idx_t row = 0; row < count; ++row) {
    if (!validity.IsValid(row)) {
      violations.Report(row, ERRCODE_NOT_NULL_VIOLATION, [&] {
        return absl::StrFormat("domain %s does not allow null values",
                               data.domain_name);
      });
    }
  }
}

void CheckConstraints(const DomainCastData& data,
                      duckdb::ExpressionExecutor& executor,
                      const duckdb::Vector& values, duckdb::idx_t count,
                      DomainViolations& violations) {
  for (duckdb::idx_t offset = 0; offset < count;
       offset += STANDARD_VECTOR_SIZE) {
    const auto size =
      std::min<duckdb::idx_t>(STANDARD_VECTOR_SIZE, count - offset);
    duckdb::DataChunk chunk;
    chunk.InitializeEmpty(duckdb::vector<duckdb::LogicalType>{data.base_type});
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
          violations.Report(row, ERRCODE_CHECK_VIOLATION, [&] {
            return absl::StrFormat(
              "value for domain %s violates check constraint \"%s\"",
              data.domain_name, data.checks[check].name);
          });
        }
        ++row;
      }
    }
  }
}

bool DomainCast(duckdb::Vector& source, duckdb::Vector& result,
                duckdb::idx_t count, duckdb::CastParameters& parameters) {
  const auto& data = parameters.cast_data->Cast<DomainCastData>();
  auto& state = parameters.local_state->Cast<DomainCastState>();

  duckdb::CastParameters base_parameters(
    parameters, data.base_cast.GetCastData(), state.base_state.get());
  duckdb::Vector value(data.base_type, count);
  const bool converted =
    data.base_cast.Cast(source, value, count, base_parameters);

  DomainViolations violations(count, parameters);
  if (data.not_null) {
    CheckNotNull(data, value, count, violations);
  }
  if (!data.checks.empty()) {
    CheckConstraints(data, *state.executor, value, count, violations);
  }
  const auto& violating = violations.Rows();
  if (violating.empty()) {
    result.Reinterpret(value);
    return converted;
  }
  duckdb::Vector copy(data.base_type, count);
  duckdb::VectorOperations::Copy(value, copy, count, 0, 0);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    if (violating[row]) {
      duckdb::FlatVector::SetNull(copy, row, true);
    }
  }
  result.Reinterpret(copy);
  return false;
}

duckdb::optional_ptr<duckdb::TypeCatalogEntry> BaseDomain(
  duckdb::ClientContext& context, duckdb::TypeCatalogEntry& domain) {
  const auto oid = domain.domain_info->base_domain_oid;
  if (!oid) {
    return nullptr;
  }
  auto& catalog = domain.ParentCatalog();
  auto entry = catalog.LookupOid(catalog.GetCatalogTransaction(context), oid);
  SDB_ASSERT(entry && entry->type == duckdb::CatalogType::TYPE_ENTRY &&
             entry->Cast<duckdb::TypeCatalogEntry>().IsDomain());
  return entry->Cast<duckdb::TypeCatalogEntry>();
}

duckdb::BoundCastInfo BindDomainCast(duckdb::BindCastInput& input,
                                     const duckdb::LogicalType& source,
                                     const duckdb::LogicalType& target) {
  if (!IsDomain(target)) {
    if (!IsDomain(source)) {
      return duckdb::BoundCastInfo{nullptr};
    }
    auto cast = input.GetCastFunction(
      duckdb::TypeCatalogEntry::WithoutDomain(source), target);
    if (cast.IsNopCast()) {
      return duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast};
    }
    return cast;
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
  std::vector<std::reference_wrapper<duckdb::TypeCatalogEntry>> chain;
  for (auto link = domain; link; link = BaseDomain(context, *link)) {
    chain.push_back(*link);
  }

  auto base_type = duckdb::TypeCatalogEntry::WithoutDomain(target);
  const bool not_null = absl::c_any_of(chain, [](const auto& link) {
    return link.get().domain_info->IsNotNull();
  });
  std::vector<DomainCheck> checks;
  for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
    auto& link = it->get();
    auto constraints = duckdb::Binder::BindDomainConstraints(
      context, link.ParentSchema(context), link.name, *link.domain_info,
      base_type);
    for (auto& constraint : constraints) {
      if (constraint->type != duckdb::ConstraintType::CHECK) {
        continue;
      }
      auto& check = constraint->Cast<duckdb::BoundCheckConstraint>();
      checks.push_back(
        {check.source.constraint_name, std::move(check.expression)});
    }
  }

  auto base_cast = input.GetCastFunction(source, base_type);
  if (!not_null && checks.empty()) {
    if (base_cast.IsNopCast()) {
      return duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast};
    }
    return base_cast;
  }
  auto data = duckdb::make_uniq<DomainCastData>(
    std::move(base_cast), std::move(base_type),
    domain->name.GetIdentifierName(), not_null);
  data->checks = std::move(checks);
  duckdb::BoundCastInfo result(DomainCast, std::move(data),
                               InitDomainCastState);
  result.has_value_checks = true;
  return result;
}

bool CombinesAsBase(const duckdb::LogicalType& left,
                    const duckdb::LogicalType& right) {
  return (IsDomain(left) || IsDomain(right)) && left != right;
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
