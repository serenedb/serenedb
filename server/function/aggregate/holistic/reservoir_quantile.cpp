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

#include <absl/algorithm/container.h>
#include <absl/hash/stable_hash.h>
#include <absl/random/distributions.h>
#include <absl/random/internal/pcg_engine.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/quantile_helpers.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
namespace {

//! The quantile defaults to the median
constexpr double DEFAULT_QUANTILE = 0.5;
constexpr int32_t DEFAULT_SAMPLE_SIZE = 8192;

template<typename T>
struct ReservoirQuantileState {
  template<typename Value>
  void Add(idx_t added, idx_t sample_size, ArenaAllocator& allocator,
           Value&& value) {
    const auto begin = rows;
    const auto end = begin + added;
    auto row = begin;
    if (HasEveryRow()) {
      if (end > capacity && capacity < sample_size) {
        Grow(std::min(end, sample_size), sample_size, allocator);
      }
#pragma clang loop unroll(disable)
      for (const auto kept = std::min(end, capacity); row < kept; ++row) {
        sample[row] = value(row - begin);
      }
      count = row;
      if (row == end) {
        rows = end;
        return;
      }
      random = Random{absl::StableHash(sample[0])};
    }
    if (next == 0) {
      const auto kept = count;
      auto draws = random;
      for (const auto drawn = std::min(end, sample_size * DRAWN_ROWS);
           row < drawn;) {
        const auto place = Below(draws, ++row);
        if (place < kept) {
          sample[place] = value(row - 1 - begin);
        }
      }
      random = draws;
      rows = row;
      if (row == end) {
        return;
      }
      StartSkipping();
    }
    for (; next < end; ++next, Skip()) {
      sample[Below(random, count)] = value(next - begin);
      log_threshold += std::log(NextRandom()) / static_cast<double>(count);
    }
    rows = end;
  }

  void Merge(const ReservoirQuantileState& other, idx_t sample_size,
             ArenaAllocator& allocator) {
    if (other.HasEveryRow()) {
      AddSample(other, sample_size, allocator);
    } else if (HasEveryRow()) {
      const auto own = *this;
      *this = other;
      sample = Allocate(count, allocator);
      capacity = count;
      std::copy_n(other.sample, count, sample);
      AddSample(own, sample_size, allocator);
    } else {
      MergeSampled(other);
    }
  }

  T* sample = nullptr;
  idx_t count = 0;

 private:
  using Random = absl::random_internal::pcg32_oneseq_engine;

  static constexpr idx_t DRAWN_ROWS = 16;
  static constexpr idx_t LEAST_ROWS = 64;

  static T* Allocate(idx_t size, ArenaAllocator& allocator) {
    return reinterpret_cast<T*>(allocator.AllocateAligned(size * sizeof(T)));
  }

  bool HasEveryRow() const { return rows == count; }

  static idx_t Below(Random& random, idx_t limit) {
    return limit <= std::numeric_limits<uint32_t>::max()
             ? absl::Uniform<uint32_t>(random, 0, static_cast<uint32_t>(limit))
             : absl::Uniform<uint64_t>(random, 0, limit);
  }

  //! Above 0, which has no logarithm, up to 1
  double NextRandom() { return 1 - absl::Uniform<double>(random, 0, 1); }

  void AddSample(const ReservoirQuantileState& other, idx_t sample_size,
                 ArenaAllocator& allocator) {
    Add(other.count, sample_size, allocator,
        [&](idx_t row) { return other.sample[row]; });
  }

  void Grow(idx_t needed, idx_t sample_size, ArenaAllocator& allocator) {
    const auto grown =
      std::min(std::max({needed, 2 * capacity, LEAST_ROWS}), sample_size);
    sample = reinterpret_cast<T*>(allocator.ReallocateAligned(
      data_ptr_cast(sample), AlignValue<idx_t>(capacity * sizeof(T)),
      grown * sizeof(T)));
    capacity = grown;
  }

  void StartSkipping() {
    const auto draw = [&](idx_t shape) {
      return std::gamma_distribution<double>{static_cast<double>(shape)}(
        random);
    };
    const auto kept = draw(count);
    log_threshold = std::log(kept / (kept + draw(rows - count + 1)));
    next = rows;
    Skip();
  }

  void Skip() {
    constexpr double kFarthest = 0x1p62;
    const auto skipped =
      std::log(NextRandom()) / std::log1p(-std::exp(log_threshold));
    next += static_cast<idx_t>(std::min(skipped, kFarthest));
  }

  void Choose(const T* from, idx_t chosen, T* to) {
    for (idx_t left = count; chosen != 0; --left, ++from) {
      if (Below(random, left) < chosen) {
        *to++ = *from;
        --chosen;
      }
    }
  }

  void MergeSampled(const ReservoirQuantileState& other) {
    idx_t own = 0;
    for (idx_t i = 0; i < count; ++i) {
      own += Below(random, rows + other.rows - i) < rows - own;
    }
    Choose(sample, own, sample);
    Choose(other.sample, count - own, sample + own);
    rows += other.rows;
    next = 0;
  }

  idx_t capacity = 0;
  idx_t rows = 0;
  idx_t next = 0;
  double log_threshold = 0;
  Random random;
};

struct ReservoirQuantileBindData : public FunctionData {
  ReservoirQuantileBindData(std::vector<double> quantiles_p,
                            idx_t sample_size_p)
    : quantiles(std::move(quantiles_p)),
      order(PercentileOrder(quantiles)),
      sample_size(sample_size_p) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ReservoirQuantileBindData>(*this);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ReservoirQuantileBindData>(other_p);
    return quantiles == other.quantiles && sample_size == other.sample_size;
  }

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function) {
    auto& bind_data = downCast<ReservoirQuantileBindData>(*bind_data_p);
    const auto& type = function.GetArguments()[0];
    serializer.WriteProperty(100, "quantiles", bind_data.quantiles);
    serializer.WriteProperty(101, "sample_size", bind_data.sample_size);
    serializer.WriteProperty(102, "decimal_type",
                             type.id() == LogicalTypeId::DECIMAL
                               ? type
                               : LogicalType{LogicalTypeId::INVALID});
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto quantiles =
      deserializer.ReadProperty<std::vector<double>>(100, "quantiles");
    const auto sample_size =
      deserializer.ReadProperty<idx_t>(101, "sample_size");
    deserializer.ReadPropertyWithExplicitDefault<LogicalType>(
      102, "decimal_type", LogicalType::INVALID);
    return std::make_unique<ReservoirQuantileBindData>(std::move(quantiles),
                                                       sample_size);
  }

  std::vector<double> quantiles;
  std::vector<idx_t> order;
  idx_t sample_size;
};

struct ReservoirQuantileOperation {
  static idx_t SampleSize(const AggregateInputData& input) {
    return downCast<ReservoirQuantileBindData>(*input.bind_data).sample_size;
  }

  template<typename STATE>
  static void Initialize(STATE& state) {
    std::construct_at(&state);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    state.Add(count, SampleSize(unary_input.input), unary_input.input.allocator,
              [&](idx_t) { return input; });
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    ConstantOperation<INPUT_TYPE, STATE, OP>(state, input, unary_input, 1);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* values,
                          AggregateUnaryInput& unary_input, const sel_t* sel,
                          const SelectionVector& isel,
                          const ValidityMask& validity, idx_t begin,
                          idx_t end) {
    const auto index = [&](idx_t row) {
      return isel.get_index(sel ? sel[row] : row);
    };
    if (!validity.CanHaveNull()) {
      state.Add(end - begin, SampleSize(unary_input.input),
                unary_input.input.allocator,
                [&](idx_t row) { return values[index(begin + row)]; });
      return;
    }
    for (idx_t row = begin; row < end; ++row) {
      const auto at = index(row);
      if (validity.RowIsValidUnsafe(at)) {
        Operation<INPUT_TYPE, STATE, OP>(state, values[at], unary_input);
      }
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input) {
    target.Merge(source, SampleSize(input), input.allocator);
  }

  static bool IgnoreNull() { return true; }
};

template<typename T>
void SelectOffset(T* values, const idx_t count, const idx_t offset) {
  irs::ordering::Select(values, count, offset, [](const T& lhs, const T& rhs) {
    return LessThan::Operation(lhs, rhs);
  });
}

template<typename T, bool LIST>
struct ReservoirPercentileOperation : public ReservoirQuantileOperation {
  template<typename RESULT_TYPE, typename STATE>
  static void Finalize(STATE& state, RESULT_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
      return;
    }
    D_ASSERT(finalize_data.input.bind_data);
    const auto& bind_data =
      downCast<ReservoirQuantileBindData>(*finalize_data.input.bind_data);
    D_ASSERT(LIST || bind_data.quantiles.size() == 1);
    const idx_t count = LIST ? bind_data.quantiles.size() : 1;
    WritePercentiles<T, LIST>(
      finalize_data.result, target, count, [&](Vector&, T* values) {
        const auto last = static_cast<double>(state.count - 1);
        idx_t begin = 0;
        for (idx_t i = 0; i < count; ++i) {
          const idx_t q = LIST ? bind_data.order[i] : 0;
          const auto offset = static_cast<idx_t>(last * bind_data.quantiles[q]);
          SelectOffset(state.sample + begin, state.count - begin,
                       offset - begin);
          values[q] = state.sample[offset];
          begin = offset;
        }
      });
  }
};

constexpr PercentileErrors kReservoirQuantileErrors{
  .null = "RESERVOIR_QUANTILE QUANTILE parameter cannot be NULL",
  .nan = "RESERVOIR_QUANTILE parameter cannot be NaN",
  .range = "RESERVOIR_QUANTILE can only take parameters in the range [0, 1]",
};

template<bool LIST>
struct ReservoirQuantileFunction {
  static AggregateFunction Get(const LogicalType& type) {
    auto function = GetImplementation(type);
    function.SetName("reservoir_quantile");
    auto& signature = function.GetSignature();
    signature.GetParameter(0).SetName("x");
    if constexpr (LIST) {
      signature.AddParameter("quantile",
                             LogicalType::LIST(LogicalType::DOUBLE));
    } else {
      signature.AddParameter("quantile", LogicalType::DOUBLE,
                             Value::DOUBLE(DEFAULT_QUANTILE));
    }
    signature.AddParameter("sample_size", LogicalType::INTEGER,
                           Value::INTEGER(DEFAULT_SAMPLE_SIZE));
    function.SetBindCallback(Bind);
    function.SetSerializeCallback(ReservoirQuantileBindData::Serialize);
    function.SetDeserializeCallback(Deserialize);
    return function;
  }

  static AggregateFunction GetImplementation(const LogicalType& type) {
    const auto result_type = PercentileType<LIST>(type);
    if (type.id() == LogicalTypeId::DECIMAL && !type.HasParameters()) {
      // stub function - the actual function is set during bind or deserialize
      return AggregateFunction({type}, result_type, nullptr, nullptr, nullptr,
                               nullptr, nullptr,
                               FunctionNullHandling::DEFAULT_NULL_HANDLING);
    }
    return irs::Resolve<DecimalTypes::With<int8_t, float, double>>(
      type.InternalType(), [&]<typename T> {
        return AggregateFunction::UnaryAggregate<
          ReservoirQuantileState<T>, T, PercentileResult<T, LIST>,
          ReservoirPercentileOperation<T, LIST>>(type, result_type);
      });
  }

  //! Binds the quantile parameter and the sample size into the bind data. They
  //! stay part of the expression tree, and the aggregate is handed them along
  //! with the input - the update callbacks only consume the leading input
  //! argument
  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto quantiles = ReadPercentiles(input, 0, kReservoirQuantileErrors);

    auto sample_size_val = input.GetNonNullConstant(2);
    auto sample_size = sample_size_val.GetValue<int32_t>();
    if (sample_size <= 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Size of the RESERVOIR_QUANTILE sample must be bigger than 0"));
    }

    auto& function = input.GetBoundFunction();
    if (function.GetArguments()[0].id() == LogicalTypeId::DECIMAL) {
      function.ReplaceImplementation(
        Get(input.GetArguments()[0]->GetReturnType()));
    }
    return std::make_unique<ReservoirQuantileBindData>(
      std::move(quantiles), NumericCast<idx_t>(sample_size));
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto bind_data =
      ReservoirQuantileBindData::Deserialize(deserializer, function);
    const auto& type = function.GetArguments()[0];
    if (type.id() == LogicalTypeId::DECIMAL) {
      function.ReplaceImplementation(Get(type));
    }
    return bind_data;
  }
};

}  // namespace

AggregateFunctionSet ReservoirQuantileFun::GetFunctions() {
  AggregateFunctionSet reservoir_quantile;
  for (const LogicalTypeId type :
       {LogicalTypeId::DECIMAL, LogicalTypeId::TINYINT, LogicalTypeId::SMALLINT,
        LogicalTypeId::INTEGER, LogicalTypeId::BIGINT, LogicalTypeId::HUGEINT,
        LogicalTypeId::FLOAT, LogicalTypeId::DOUBLE}) {
    reservoir_quantile.AddFunction(ReservoirQuantileFunction<false>::Get(type));
    reservoir_quantile.AddFunction(ReservoirQuantileFunction<true>::Get(type));
  }
  return reservoir_quantile;
}

}  // namespace duckdb
