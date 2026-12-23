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

#include "iresearch/utils/string_distance.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kHammingUnequal =
  "Mismatch Function: Strings must be of equal length!";
constexpr std::string_view kHammingEmpty =
  "Mismatch Function: Strings must be of length > 0!";
constexpr std::string_view kJaccardUnequal =
  "Jaccard Function: Bit strings must be of equal length!";
constexpr std::string_view kJaccardEmpty =
  "Jaccard Function: An argument too short!";
constexpr std::string_view kUnreachable =
  "the allowed edits can't turn one string into the other";
constexpr std::string_view kNegativeMax = "max must not be negative";
constexpr std::string_view kCostOutOfRange =
  "edit costs must be between 0 and 2147483647";
constexpr std::string_view kCheapSwap =
  "swap_cost needs ins_cost and del_cost, and must be at least half of their "
  "sum";

constexpr int64_t kLargestCost = std::numeric_limits<int32_t>::max();
constexpr uint64_t kNoLimit = std::numeric_limits<uint64_t>::max();

constexpr idx_t kStrings = 2;
constexpr idx_t kFirstCost = 3;
constexpr idx_t kMaxArguments = 7;
constexpr idx_t kPostgresFirstCost = 2;
constexpr idx_t kPostgresEndCost = 5;

using Arguments = std::array<UnifiedVectorFormat, kMaxArguments>;
using Limits = std::array<uint64_t, STANDARD_VECTOR_SIZE>;

[[noreturn]] IRS_NO_INLINE void ThrowInvalidInput(std::string_view message) {
  throw InvalidInputException(std::string{message});
}

template<typename F>
void WithBatch(DataChunk& args, ExpressionState& state, Vector& result,
               idx_t strict, F&& compute) {
  const idx_t count = args.size();
  Arguments arguments;
  bool nulls = false;
  for (idx_t i = 0; i < args.ColumnCount(); ++i) {
    args.data[i].ToUnifiedFormat(arguments[i]);
    nulls |= i < strict && arguments[i].validity.CanHaveNull();
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto& validity = FlatVector::ValidityMutable(result);
  validity.Reset(count);
  std::array<sel_t, STANDARD_VECTOR_SIZE> valid_rows;
  idx_t valid_count = nulls ? 0 : count;
  for (idx_t row = 0; nulls && row < count; ++row) {
    bool valid = true;
    for (idx_t i = 0; i < strict; ++i) {
      const auto& argument = arguments[i];
      valid &= argument.validity.RowIsValid(argument.sel->get_index(row));
    }
    if (valid) {
      valid_rows[valid_count++] = static_cast<sel_t>(row);
    } else {
      validity.SetInvalid(row);
    }
  }
  if (valid_count == 0) {
    return;
  }
  const auto text = [&](idx_t i) {
    return irs::StringArgument{
      .data = UnifiedVectorFormat::GetData<string_t>(arguments[i]),
      .sel = arguments[i].sel->data(),
      .constant = args.data[i].GetVectorType() == VectorType::CONSTANT_VECTOR,
    };
  };
  const irs::DistanceBatch batch{
    .unit = args.data[0].GetType().id() == LogicalTypeId::BLOB
              ? irs::TextUnit::Byte
              : irs::TextUnit::Character,
    .a = text(0),
    .b = text(1),
    .rows = nulls ? valid_rows.data() : nullptr,
    .count = valid_count,
    .context = state.HasContext() ? &state.GetContext() : nullptr,
  };
  compute(batch, arguments);
}

template<typename F>
void ForEachRow(const irs::DistanceBatch& batch, F&& f) {
  for (size_t i = 0; i < batch.count; ++i) {
    f(batch.rows ? batch.rows[i] : i);
  }
}

template<typename T>
std::optional<T> ValueAt(const UnifiedVectorFormat& argument, idx_t row) {
  const idx_t index = argument.sel->get_index(row);
  if (!argument.validity.RowIsValid(index)) {
    return {};
  }
  return UnifiedVectorFormat::GetData<T>(argument)[index];
}

const UnifiedVectorFormat* Given(const DataChunk& args,
                                 const Arguments& arguments, idx_t i) {
  const bool omitted =
    i >= args.ColumnCount() ||
    (args.data[i].GetVectorType() == VectorType::CONSTANT_VECTOR &&
     ConstantVector::IsNull(args.data[i]));
  return omitted ? nullptr : &arguments[i];
}

template<bool kNegativeIsUnlimited = false>
const uint64_t* ReadLimits(const irs::DistanceBatch& batch,
                           const UnifiedVectorFormat* max, Limits& limits) {
  if (!max) {
    return nullptr;
  }
  ForEachRow(batch, [&](idx_t row) {
    const auto limit = ValueAt<int64_t>(*max, row);
    if (!kNegativeIsUnlimited && limit && *limit < 0) {
      ThrowInvalidInput(kNegativeMax);
    }
    limits[row] =
      limit && *limit >= 0 ? static_cast<uint64_t>(*limit) : kNoLimit;
  });
  return limits.data();
}

struct Edits {
  irs::EditCosts costs;

  constexpr bool ReachEverything() const {
    return costs.insertion != irs::kNotAllowed &&
           costs.deletion != irs::kNotAllowed;
  }

  void Compute(const irs::DistanceBatch& batch, const uint64_t* limits,
               int64_t* distances) const {
    irs::EditDistances(costs, batch, limits, distances);
    if (ReachEverything()) {
      return;
    }
    ForEachRow(batch, [&](idx_t row) {
      if (distances[row] == irs::kImpossible) {
        ThrowInvalidInput(kUnreachable);
      }
    });
  }

  int64_t Largest(size_t a, size_t b) const {
    return irs::LargestEditDistance(costs, a, b);
  }
};

struct Alignment {
  static void Compute(const irs::DistanceBatch& batch, const uint64_t* limits,
                      int64_t* distances) {
    irs::AlignmentDistances(batch, limits, distances);
  }

  static int64_t Largest(size_t a, size_t b) {
    return static_cast<int64_t>(std::max(a, b));
  }
};

class Lengths {
 public:
  Lengths(irs::TextUnit unit, const irs::StringArgument& texts)
    : _unit{unit}, _texts{texts}, _constant{texts.constant ? Count(0) : 0} {}

  size_t operator[](idx_t row) const {
    return _texts.constant ? _constant : Count(row);
  }

 private:
  size_t Count(idx_t row) const {
    const auto& text = _texts[row];
    return _unit == irs::TextUnit::Byte ? text.GetSize()
                                        : Length<string_t, size_t>(text);
  }

  irs::TextUnit _unit;
  const irs::StringArgument& _texts;
  size_t _constant;
};

uint64_t LongestDistance(int64_t largest, std::optional<double> min) {
  const auto most = static_cast<double>(largest);
  const double allowed = min ? most * (1 - *min) : most;
  if (allowed < 0) {
    return 0;
  }
  return allowed < most ? static_cast<uint64_t>(allowed) + 1
                        : static_cast<uint64_t>(largest);
}

template<typename Measure>
void ComputeSimilarities(const Measure& measure,
                         const irs::DistanceBatch& batch,
                         const UnifiedVectorFormat* min, double* similarities) {
  const Lengths a{batch.unit, batch.a};
  const Lengths b{batch.unit, batch.b};
  std::array<int64_t, STANDARD_VECTOR_SIZE> largest;
  Limits limits;
  ForEachRow(batch, [&](idx_t row) {
    largest[row] = measure.Largest(a[row], b[row]);
    if (min) {
      limits[row] = LongestDistance(largest[row], ValueAt<double>(*min, row));
    }
  });
  std::array<int64_t, STANDARD_VECTOR_SIZE> distances;
  measure.Compute(batch, min ? limits.data() : nullptr, distances.data());
  ForEachRow(batch, [&](idx_t row) {
    const double similarity =
      largest[row] == 0 ? 1
                        : 1 - static_cast<double>(distances[row]) /
                                static_cast<double>(largest[row]);
    const auto least = min ? ValueAt<double>(*min, row) : std::nullopt;
    similarities[row] = !least || similarity >= *least ? similarity : 0;
  });
}

template<auto kMeasure>
void Distance(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      Limits limits;
      kMeasure.Compute(
        batch, ReadLimits(batch, Given(args, arguments, kStrings), limits),
        FlatVector::GetDataMutable<int64_t>(result));
    });
}

template<auto kMeasure>
void Similarity(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      ComputeSimilarities(kMeasure, batch, Given(args, arguments, kStrings),
                          FlatVector::GetDataMutable<double>(result));
    });
}

template<typename CostAt>
irs::EditCosts ReadCosts(idx_t first, idx_t end, CostAt&& cost_at) {
  const auto read = [&](idx_t i) {
    const std::optional<int64_t> cost =
      i < end ? cost_at(i) : std::optional<int64_t>{};
    if (cost && (*cost < 0 || *cost > kLargestCost)) {
      ThrowInvalidInput(kCostOutOfRange);
    }
    return cost.value_or(irs::kNotAllowed);
  };
  const irs::EditCosts costs{
    .insertion = read(first),
    .deletion = read(first + 1),
    .substitution = read(first + 2),
    .swap = read(first + 3),
  };
  if (costs.swap != irs::kNotAllowed &&
      (!Edits{costs}.ReachEverything() ||
       2 * costs.swap < costs.insertion + costs.deletion)) {
    ThrowInvalidInput(kCheapSwap);
  }
  return costs;
}

struct EditCostsData final : FunctionData {
  explicit EditCostsData(const irs::EditCosts& edit_costs)
    : costs{edit_costs} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<EditCostsData>(costs);
  }

  bool Equals(const FunctionData& other) const final {
    return costs == other.Cast<EditCostsData>().costs;
  }

  irs::EditCosts costs;
};

template<typename F>
void ForEachCosts(const ExpressionState& state, const irs::DistanceBatch& batch,
                  const Arguments& arguments, idx_t first, idx_t end, F&& f) {
  if (const auto& bound =
        state.expr.Cast<BoundFunctionExpression>().BindInfo()) {
    f(Edits{bound->Cast<EditCostsData>().costs}, batch);
    return;
  }
  const auto costs_at = [&](idx_t row) {
    return ReadCosts(first, end, [&](idx_t i) {
      return ValueAt<int64_t>(arguments[i], row);
    });
  };
  std::array<sel_t, STANDARD_VECTOR_SIZE> rows;
  idx_t count = 0;
  ForEachRow(batch,
             [&](idx_t row) { rows[count++] = static_cast<sel_t>(row); });
  for (idx_t from = 0; from < count;) {
    const auto costs = costs_at(rows[from]);
    idx_t to = from + 1;
    while (to < count && costs_at(rows[to]) == costs) {
      ++to;
    }
    auto same_costs = batch;
    same_costs.rows = rows.data() + from;
    same_costs.count = to - from;
    f(Edits{costs}, same_costs);
    from = to;
  }
}

void EditDistance(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      Limits limits;
      const uint64_t* most =
        ReadLimits(batch, Given(args, arguments, kStrings), limits);
      ForEachCosts(state, batch, arguments, kFirstCost, kMaxArguments,
                   [&](const Edits& edits, const irs::DistanceBatch& same) {
                     edits.Compute(same, most,
                                   FlatVector::GetDataMutable<int64_t>(result));
                   });
    });
}

void EditSimilarity(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      ForEachCosts(state, batch, arguments, kFirstCost, kMaxArguments,
                   [&](const Edits& edits, const irs::DistanceBatch& same) {
                     ComputeSimilarities(
                       edits, same, Given(args, arguments, kStrings),
                       FlatVector::GetDataMutable<double>(result));
                   });
    });
}

void PostgresCosts(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, args.ColumnCount(),
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      Limits limits;
      const uint64_t* most = ReadLimits<true>(
        batch, Given(args, arguments, kPostgresEndCost), limits);
      ForEachCosts(state, batch, arguments, kPostgresFirstCost,
                   kPostgresEndCost,
                   [&](const Edits& edits, const irs::DistanceBatch& same) {
                     edits.Compute(same, most,
                                   FlatVector::GetDataMutable<int64_t>(result));
                   });
    });
}

void PostgresLimit(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result, args.ColumnCount(),
            [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
              Limits limits;
              irs::EditDistances(
                irs::kLevenshtein, batch,
                ReadLimits<true>(batch, &arguments[kStrings], limits),
                FlatVector::GetDataMutable<int64_t>(result));
            });
}

template<irs::JaroMetric kMetric>
void Jaro(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      const auto* min = Given(args, arguments, kStrings);
      std::array<double, STANDARD_VECTOR_SIZE> cutoffs;
      if (min) {
        ForEachRow(batch, [&](idx_t row) {
          cutoffs[row] = ValueAt<double>(*min, row).value_or(0);
        });
      }
      irs::JaroSimilarities(kMetric, batch, min ? cutoffs.data() : nullptr,
                            FlatVector::GetDataMutable<double>(result));
    });
}

void Hamming(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result, kStrings,
            [&](const irs::DistanceBatch& batch, const Arguments&) {
              auto* distances = FlatVector::GetDataMutable<int64_t>(result);
              irs::EditDistances(irs::kHamming, batch, nullptr, distances);
              ForEachRow(batch, [&](idx_t row) {
                if (distances[row] == irs::kImpossible) {
                  ThrowInvalidInput(kHammingUnequal);
                }
                if (batch.a[row].Empty()) {
                  ThrowInvalidInput(kHammingEmpty);
                }
              });
            });
}

template<bool kRefusesEmpty>
void HammingBits(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result, kStrings,
            [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
              Limits limits;
              const uint64_t* most =
                ReadLimits(batch, Given(args, arguments, kStrings), limits);
              auto* distances = FlatVector::GetDataMutable<int64_t>(result);
              ForEachRow(batch, [&](idx_t row) {
                const string_t& a = batch.a[row];
                const string_t& b = batch.b[row];
                if (Bit::BitLength(a) != Bit::BitLength(b)) {
                  ThrowInvalidInput(kHammingUnequal);
                }
                if (kRefusesEmpty && Bit::BitLength(a) == 0) {
                  ThrowInvalidInput(kHammingEmpty);
                }
                const uint64_t distance = Bit::CountDifferent(a, b);
                distances[row] = static_cast<int64_t>(
                  most && distance > most[row] ? most[row] + 1 : distance);
              });
            });
}

template<bool kRefusesEmpty>
void Jaccard(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      if (kRefusesEmpty) {
        ForEachRow(batch, [&](idx_t row) {
          if (batch.a[row].Empty() || batch.b[row].Empty()) {
            ThrowInvalidInput(kJaccardEmpty);
          }
        });
      }
      auto* similarities = FlatVector::GetDataMutable<double>(result);
      irs::JaccardSimilarities(batch, similarities);
      if (const auto* min = Given(args, arguments, kStrings)) {
        ForEachRow(batch, [&](idx_t row) {
          const auto least = ValueAt<double>(*min, row);
          similarities[row] =
            !least || similarities[row] >= *least ? similarities[row] : 0;
        });
      }
    });
}

template<bool kRefusesEmpty>
void JaccardBits(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result, kStrings,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      const auto* min = Given(args, arguments, kStrings);
      auto* similarities = FlatVector::GetDataMutable<double>(result);
      ForEachRow(batch, [&](idx_t row) {
        const string_t& a = batch.a[row];
        const string_t& b = batch.b[row];
        if (Bit::BitLength(a) != Bit::BitLength(b)) {
          ThrowInvalidInput(kJaccardUnequal);
        }
        if (kRefusesEmpty && Bit::BitLength(a) == 0) {
          ThrowInvalidInput(kJaccardEmpty);
        }
        const idx_t common = Bit::CountCommon(a, b);
        const idx_t all = Bit::BitCount(a) + Bit::BitCount(b) - common;
        const double similarity =
          all == 0 ? 0
                   : static_cast<double>(common) / static_cast<double>(all);
        const auto least = min ? ValueAt<double>(*min, row) : std::nullopt;
        similarities[row] = !least || similarity >= *least ? similarity : 0;
      });
    });
}

std::unique_ptr<FunctionData> BindMax(BindScalarFunctionInput& input) {
  const auto max = input.TryGetConstant(kStrings);
  if (!max) {
    input.GetBoundFunction().SetFallible();
  } else if (!max->IsNull() && max->GetValue<int64_t>() < 0) {
    ThrowInvalidInput(kNegativeMax);
  }
  return nullptr;
}

template<idx_t kFirst, idx_t kEnd, bool kNullable>
std::unique_ptr<FunctionData> BindCosts(BindScalarFunctionInput& input) {
  std::array<std::optional<Value>, kMaxArguments> given;
  bool constant = true;
  for (idx_t i = kFirst; i < kEnd; ++i) {
    given[i] = input.TryGetConstant(i);
    constant &= given[i] && (kNullable || !given[i]->IsNull());
  }
  if (!constant) {
    input.GetBoundFunction().SetFallible();
    return nullptr;
  }
  const auto costs =
    ReadCosts(kFirst, kEnd, [&](idx_t i) -> std::optional<int64_t> {
      if (given[i]->IsNull()) {
        return {};
      }
      return given[i]->GetValue<int64_t>();
    });
  if (!Edits{costs}.ReachEverything()) {
    input.GetBoundFunction().SetFallible();
  }
  return std::make_unique<EditCostsData>(costs);
}

constexpr bind_scalar_function_t kBindEditCosts =
  BindCosts<kFirstCost, kMaxArguments, true>;

constexpr bind_scalar_function_t kBindPostgresCosts =
  BindCosts<kPostgresFirstCost, kPostgresEndCost, false>;

std::unique_ptr<FunctionData> BindEditDistance(BindScalarFunctionInput& input) {
  BindMax(input);
  return kBindEditCosts(input);
}

ScalarFunction MeasureOf(const LogicalType& type, const LogicalType& result,
                         scalar_function_t function,
                         bind_scalar_function_t bind = nullptr) {
  ScalarFunction measure({}, result, std::move(function), bind);
  measure.GetSignature().AddParameter("s1", type).AddParameter("s2", type);
  return measure;
}

ScalarFunctionSet TextMeasures(const LogicalType& result,
                               const scalar_function_t& function) {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    set.AddFunction(MeasureOf(type, result, function));
  }
  return set;
}

ScalarFunctionSet LengthChecked(const LogicalType& result,
                                const scalar_function_t& text,
                                const scalar_function_t& bits) {
  ScalarFunctionSet set;
  for (const auto& type :
       {LogicalType::VARCHAR, LogicalType::BLOB, LogicalType::BIT}) {
    auto measure =
      MeasureOf(type, result, type == LogicalType::BIT ? bits : text);
    measure.SetFallible();
    set.AddFunction(std::move(measure));
  }
  return set;
}

void AddLimit(ScalarFunction& measure) {
  const LogicalType type = measure.GetReturnType();
  measure.GetSignature().AddParameter(
    type == LogicalType::BIGINT ? "max" : "min", type, Value(type));
  measure.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
}

ScalarFunctionSet Limited(const LogicalType& result,
                          const scalar_function_t& function,
                          bool fallible = false) {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    auto measure = MeasureOf(type, result, function,
                             result == LogicalType::BIGINT ? BindMax : nullptr);
    AddLimit(measure);
    if (fallible) {
      measure.SetFallible();
    }
    set.AddFunction(std::move(measure));
  }
  return set;
}

void AddBits(ScalarFunctionSet& set, const LogicalType& result,
             const scalar_function_t& function) {
  auto bits = MeasureOf(LogicalType::BIT, result, function);
  AddLimit(bits);
  bits.SetFallible();
  set.AddFunction(std::move(bits));
}

ScalarFunctionSet WithEditCosts(const LogicalType& result,
                                const scalar_function_t& function,
                                bind_scalar_function_t bind) {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    auto measure = MeasureOf(type, result, function, bind);
    AddLimit(measure);
    measure.GetSignature()
      .AddParameter("ins_cost", LogicalType::BIGINT, Value::BIGINT(1))
      .AddParameter("del_cost", LogicalType::BIGINT, Value::BIGINT(1))
      .AddParameter("sub_cost", LogicalType::BIGINT, Value::BIGINT(1))
      .AddParameter("swap_cost", LogicalType::BIGINT,
                    Value(LogicalType::BIGINT));
    set.AddFunction(std::move(measure));
  }
  return set;
}

ScalarFunction WithPostgresCosts(const LogicalType& type) {
  auto distance = MeasureOf(type, LogicalType::BIGINT, PostgresCosts,
                            kBindPostgresCosts);
  distance.GetSignature()
    .AddParameter("ins_cost", LogicalType::BIGINT)
    .AddParameter("del_cost", LogicalType::BIGINT)
    .AddParameter("sub_cost", LogicalType::BIGINT);
  return distance;
}

constexpr Edits kLevenshtein{irs::kLevenshtein};
constexpr Edits kDamerauLevenshtein{irs::kDamerauLevenshtein};
constexpr Edits kLcs{irs::kLcs};
constexpr Edits kHamming{irs::kHamming};
constexpr Alignment kAlignment;

}  // namespace

ScalarFunctionSet EditDistanceFun::GetFunctions() {
  return WithEditCosts(LogicalType::BIGINT, EditDistance, BindEditDistance);
}

ScalarFunctionSet EditSimilarityFun::GetFunctions() {
  return WithEditCosts(LogicalType::DOUBLE, EditSimilarity, kBindEditCosts);
}

ScalarFunctionSet LevenshteinDistanceFun::GetFunctions() {
  return Limited(LogicalType::BIGINT, Distance<kLevenshtein>);
}

ScalarFunctionSet LevenshteinSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Similarity<kLevenshtein>);
}

ScalarFunctionSet DamerauLevenshteinDistanceFun::GetFunctions() {
  return Limited(LogicalType::BIGINT, Distance<kDamerauLevenshtein>);
}

ScalarFunctionSet DamerauLevenshteinSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Similarity<kDamerauLevenshtein>);
}

ScalarFunctionSet LcsDistanceFun::GetFunctions() {
  return Limited(LogicalType::BIGINT, Distance<kLcs>);
}

ScalarFunctionSet LcsSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Similarity<kLcs>);
}

ScalarFunctionSet HammingDistanceFun::GetFunctions() {
  auto set = Limited(LogicalType::BIGINT, Distance<kHamming>, true);
  AddBits(set, LogicalType::BIGINT, HammingBits<false>);
  return set;
}

ScalarFunctionSet HammingSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Similarity<kHamming>, true);
}

ScalarFunctionSet OsaDistanceFun::GetFunctions() {
  return Limited(LogicalType::BIGINT, Distance<kAlignment>);
}

ScalarFunctionSet OsaSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Similarity<kAlignment>);
}

ScalarFunctionSet JaroSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Jaro<irs::JaroMetric::Jaro>);
}

ScalarFunctionSet JaroWinklerSimilarityFun::GetFunctions() {
  return Limited(LogicalType::DOUBLE, Jaro<irs::JaroMetric::JaroWinkler>);
}

ScalarFunctionSet JaccardSimilarityFun::GetFunctions() {
  auto set = Limited(LogicalType::DOUBLE, Jaccard<false>);
  AddBits(set, LogicalType::DOUBLE, JaccardBits<false>);
  return set;
}

ScalarFunctionSet LevenshteinFun::GetFunctions() {
  auto set = TextMeasures(LogicalType::BIGINT, Distance<kLevenshtein>);
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    set.AddFunction(WithPostgresCosts(type));
  }
  return set;
}

ScalarFunctionSet LevenshteinLessEqualFun::GetFunctions() {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    for (auto distance : {MeasureOf(type, LogicalType::BIGINT, PostgresLimit),
                          WithPostgresCosts(type)}) {
      distance.GetSignature().AddParameter("max_d", LogicalType::BIGINT);
      set.AddFunction(std::move(distance));
    }
  }
  return set;
}

ScalarFunctionSet DamerauLevenshteinFun::GetFunctions() {
  return TextMeasures(LogicalType::BIGINT, Distance<kDamerauLevenshtein>);
}

ScalarFunctionSet HammingFun::GetFunctions() {
  return LengthChecked(LogicalType::BIGINT, Hamming, HammingBits<true>);
}

ScalarFunctionSet JaccardFun::GetFunctions() {
  return LengthChecked(LogicalType::DOUBLE, Jaccard<true>, JaccardBits<true>);
}

}  // namespace duckdb
