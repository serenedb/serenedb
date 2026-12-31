////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

struct PercentileErrors {
  std::string_view null;
  std::string_view nan;
  std::string_view range;
};

std::vector<double> ReadPercentiles(const BindAggregateFunctionInput& input,
                                    double least,
                                    const PercentileErrors& errors);

// stub function - the actual function is set during bind or deserialize
inline AggregateFunction QuantileStub(const LogicalType& type,
                                      const LogicalType& result_type,
                                      const FunctionParameterKind kind) {
  AggregateFunction stub({}, result_type, nullptr, nullptr, nullptr, nullptr,
                         nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING);
  stub.GetSignature().AddParameter("x", type, {}, kind);
  return stub;
}

inline std::vector<idx_t> PercentileOrder(std::span<const double> percentiles) {
  auto order = irs::Indexes<idx_t>(percentiles.size());
  absl::c_sort(order, [&](idx_t lhs, idx_t rhs) {
    return percentiles[lhs] < percentiles[rhs];
  });
  return order;
}

template<bool LIST>
LogicalType PercentileType(const LogicalType& type) {
  return LIST ? LogicalType::LIST(type) : type;
}

template<typename T, bool LIST>
using PercentileResult = std::conditional_t<LIST, list_entry_t, T>;

template<typename WRITE>
list_entry_t AppendPercentiles(Vector& list, const idx_t count, WRITE write) {
  const auto begin = ListVector::GetListSize(list);
  ListVector::Reserve(list, begin + count);
  write(ListVector::GetChildMutable(list), begin);
  ListVector::SetListSize(list, begin + count);
  return {begin, count};
}

template<typename T, bool LIST, typename WRITE>
void WritePercentiles(Vector& result, PercentileResult<T, LIST>& target,
                      [[maybe_unused]] const idx_t count, WRITE write) {
  if constexpr (LIST) {
    target = AppendPercentiles(
      result, count, [&](Vector& child, const idx_t begin) {
        write(child, FlatVector::GetDataMutable<T>(child) + begin);
      });
  } else {
    write(result, &target);
  }
}

// Avoid using naked Values in inner loops...
struct QuantileValue {
  explicit QuantileValue(const Value& v) : val(v), dbl(v.GetValue<double>()) {
    const auto& type = val.type();
    switch (type.id()) {
      case LogicalTypeId::DECIMAL: {
        integral = IntegralValue::Get(v);
        scaling = kPowersOfTen<hugeint_t>[DecimalType::GetScale(type)];
        break;
      }
      default:
        break;
    }
  }

  Value val;

  // DOUBLE
  double dbl;

  // DECIMAL
  hugeint_t integral;
  hugeint_t scaling;

  bool operator==(const QuantileValue& other) const { return val == other.val; }
};

struct QuantileBindData : public FunctionData {
  explicit QuantileBindData(ClientContext& context) : context(context) {}
  QuantileBindData(ClientContext& context, std::span<const double> percentiles);
  QuantileBindData(const QuantileBindData& other) = default;

  static std::unique_ptr<FunctionData> BindMedian(
    BindAggregateFunctionInput& input);

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<QuantileBindData>(*this);
  }
  bool Equals(const FunctionData& other_p) const override;

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function);

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function);

  ClientContext& context;
  std::vector<QuantileValue> quantiles;
  std::vector<idx_t> order;
  bool desc = false;
};

}  // namespace duckdb
