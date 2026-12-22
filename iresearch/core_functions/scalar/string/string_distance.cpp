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

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar/string_common.hpp"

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
constexpr std::string_view kCostOutOfRange =
  "levenshtein costs must be between 0 and 2147483647";

constexpr int64_t kLargestCost = std::numeric_limits<int32_t>::max();

constexpr idx_t kMaxArguments = 6;

using Arguments = std::array<UnifiedVectorFormat, kMaxArguments>;

template<typename F>
void WithBatch(DataChunk& args, ExpressionState& state, Vector& result,
               F&& compute) {
  const idx_t count = args.size();
  const idx_t columns = args.ColumnCount();
  Arguments arguments;
  bool nulls = false;
  for (idx_t i = 0; i < columns; ++i) {
    args.data[i].ToUnifiedFormat(arguments[i]);
    nulls |= arguments[i].validity.CanHaveNull();
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto& validity = FlatVector::ValidityMutable(result);
  validity.Reset(count);
  std::array<sel_t, STANDARD_VECTOR_SIZE> valid_rows;
  idx_t valid_count = nulls ? 0 : count;
  for (idx_t row = 0; nulls && row < count; ++row) {
    bool valid = true;
    for (idx_t i = 0; i < columns; ++i) {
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
  const auto check_interrupt = [&] { state.InterruptCheck(); };
  const irs::DistanceContext context{
    .check_interrupt = check_interrupt,
    .allocator = state.HasContext() ? BufferAllocator::Get(state.GetContext())
                                    : Allocator::DefaultAllocator(),
  };
  const irs::DistanceBatch batch{
    .unit = args.data[0].GetType().id() == LogicalTypeId::BLOB
              ? irs::TextUnit::Byte
              : irs::TextUnit::Character,
    .a = text(0),
    .b = text(1),
    .rows = nulls ? valid_rows.data() : nullptr,
    .count = valid_count,
    .context = context,
  };
  compute(batch, arguments);
}

template<typename F>
void ForEachRow(const irs::DistanceBatch& batch, F&& f) {
  for (size_t i = 0; i < batch.count; ++i) {
    f(batch.rows ? batch.rows[i] : i);
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowInvalidInput(std::string_view message) {
  throw InvalidInputException(std::string{message});
}

template<typename T>
T ValueAt(const UnifiedVectorFormat& argument, idx_t row) {
  return UnifiedVectorFormat::GetData<T>(
    argument)[argument.sel->get_index(row)];
}

uint64_t LimitAt(const UnifiedVectorFormat& argument, idx_t row) {
  const auto limit = ValueAt<int64_t>(argument, row);
  return limit < 0 ? std::numeric_limits<uint64_t>::max()
                   : static_cast<uint64_t>(limit);
}

template<irs::EditMetric kMetric>
void EditDistance(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      std::array<uint64_t, STANDARD_VECTOR_SIZE> limits;
      const bool limited = args.ColumnCount() == 3;
      if (limited) {
        ForEachRow(batch, [&](idx_t row) {
          limits[row] = LimitAt(arguments[2], row);
        });
      }
      irs::EditDistances(kMetric, batch, limited ? limits.data() : nullptr,
                         FlatVector::GetDataMutable<int64_t>(result));
    });
}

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

template<irs::EditMetric kEditMetric, int kScale>
struct Ratio {
  using Value = double;

  static constexpr auto kMetric = kEditMetric;

  static uint64_t Largest(size_t a, size_t b) {
    return kMetric == irs::EditMetric::Indel ? a + b : std::max(a, b);
  }

  static uint64_t Limit(uint64_t largest, double cutoff) {
    const auto most = static_cast<double>(largest);
    const double allowed = most * (1 - cutoff / kScale);
    if (allowed < 0) {
      return 0;
    }
    return allowed < most ? static_cast<uint64_t>(allowed) + 1 : largest;
  }

  static double Of(uint64_t largest, int64_t distance) {
    return largest == 0 ? kScale
                        : kScale * (1 - static_cast<double>(distance) /
                                          static_cast<double>(largest));
  }
};

struct CommonCharacters {
  using Value = int64_t;

  static constexpr auto kMetric = irs::EditMetric::Indel;

  static uint64_t Largest(size_t a, size_t b) { return a + b; }

  static uint64_t Limit(uint64_t largest, int64_t cutoff) {
    const auto wanted = static_cast<uint64_t>(std::max<int64_t>(cutoff, 0));
    return largest - 2 * std::min(wanted, largest / 2);
  }

  static int64_t Of(uint64_t largest, int64_t distance) {
    return (static_cast<int64_t>(largest) - distance) / 2;
  }
};

template<typename Score>
void EditScore(DataChunk& args, ExpressionState& state, Vector& result) {
  using Value = typename Score::Value;
  WithBatch(
    args, state, result,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      const Lengths a{batch.unit, batch.a};
      const Lengths b{batch.unit, batch.b};
      const bool limited = args.ColumnCount() == 3;
      std::array<uint64_t, STANDARD_VECTOR_SIZE> largest;
      std::array<uint64_t, STANDARD_VECTOR_SIZE> limits;
      ForEachRow(batch, [&](idx_t row) {
        largest[row] = Score::Largest(a[row], b[row]);
        if (limited) {
          limits[row] =
            Score::Limit(largest[row], ValueAt<Value>(arguments[2], row));
        }
      });
      std::array<int64_t, STANDARD_VECTOR_SIZE> distances;
      irs::EditDistances(Score::kMetric, batch,
                         limited ? limits.data() : nullptr, distances.data());
      auto* scores = FlatVector::GetDataMutable<Value>(result);
      ForEachRow(batch, [&](idx_t row) {
        const Value score = Score::Of(largest[row], distances[row]);
        scores[row] =
          limited && score < ValueAt<Value>(arguments[2], row) ? 0 : score;
      });
    });
}

irs::EditCosts CostsAt(const Arguments& arguments, idx_t row) {
  const irs::EditCosts costs{
    .insertion = ValueAt<int64_t>(arguments[2], row),
    .deletion = ValueAt<int64_t>(arguments[3], row),
    .substitution = ValueAt<int64_t>(arguments[4], row),
  };
  const auto [least, most] =
    std::minmax({costs.insertion, costs.deletion, costs.substitution});
  if (least < 0 || most > kLargestCost) {
    ThrowInvalidInput(kCostOutOfRange);
  }
  return costs;
}

void ComputeWeighted(const irs::DistanceBatch& batch,
                     const Arguments& arguments, int64_t* distances) {
  std::array<sel_t, STANDARD_VECTOR_SIZE> rows;
  idx_t count = 0;
  ForEachRow(batch,
             [&](idx_t row) { rows[count++] = static_cast<sel_t>(row); });
  for (idx_t from = 0; from < count;) {
    const auto costs = CostsAt(arguments, rows[from]);
    idx_t to = from + 1;
    while (to < count && CostsAt(arguments, rows[to]) == costs) {
      ++to;
    }
    auto same_costs = batch;
    same_costs.rows = rows.data() + from;
    same_costs.count = to - from;
    irs::WeightedEditDistances(costs, same_costs, distances);
    from = to;
  }
}

void WeightedLevenshtein(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  WithBatch(
    args, state, result,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      auto* distances = FlatVector::GetDataMutable<int64_t>(result);
      ComputeWeighted(batch, arguments, distances);
      if (args.ColumnCount() == kMaxArguments) {
        ForEachRow(batch, [&](idx_t row) {
          const uint64_t limit = LimitAt(arguments.back(), row);
          if (static_cast<uint64_t>(distances[row]) > limit) {
            distances[row] = static_cast<int64_t>(limit + 1);
          }
        });
      }
    });
}

template<irs::JaroMetric kMetric>
void Jaro(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(
    args, state, result,
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      std::array<double, STANDARD_VECTOR_SIZE> cutoffs;
      const bool limited = args.ColumnCount() == 3;
      if (limited) {
        ForEachRow(batch, [&](idx_t row) {
          cutoffs[row] = ValueAt<double>(arguments[2], row);
        });
      }
      irs::JaroSimilarities(kMetric, batch, limited ? cutoffs.data() : nullptr,
                            FlatVector::GetDataMutable<double>(result));
    });
}

void Hamming(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result,
            [&](const irs::DistanceBatch& batch, const Arguments&) {
              auto* distances = FlatVector::GetDataMutable<int64_t>(result);
              irs::HammingDistances(batch, distances);
              ForEachRow(batch, [&](idx_t row) {
                if (distances[row] == irs::kDifferentLengths) {
                  ThrowInvalidInput(kHammingUnequal);
                }
                if (batch.a[row].Empty()) {
                  ThrowInvalidInput(kHammingEmpty);
                }
              });
            });
}

void Jaccard(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result,
            [&](const irs::DistanceBatch& batch, const Arguments&) {
              ForEachRow(batch, [&](idx_t row) {
                if (batch.a[row].Empty() || batch.b[row].Empty()) {
                  ThrowInvalidInput(kJaccardEmpty);
                }
              });
              irs::JaccardSimilarities(
                batch, FlatVector::GetDataMutable<double>(result));
            });
}

void HammingBits(DataChunk& args, ExpressionState&, Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, int64_t>(
    args.data[0], args.data[1], result,
    [](const string_t& left, const string_t& right) {
      if (Bit::BitLength(left) != Bit::BitLength(right)) {
        ThrowInvalidInput(kHammingUnequal);
      }
      if (Bit::BitLength(left) == 0) {
        ThrowInvalidInput(kHammingEmpty);
      }
      return static_cast<int64_t>(Bit::CountDifferent(left, right));
    });
}

void JaccardBits(DataChunk& args, ExpressionState&, Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, double>(
    args.data[0], args.data[1], result,
    [](const string_t& left, const string_t& right) {
      if (Bit::BitLength(left) != Bit::BitLength(right)) {
        ThrowInvalidInput(kJaccardUnequal);
      }
      if (Bit::BitLength(left) == 0) {
        ThrowInvalidInput(kJaccardEmpty);
      }
      const idx_t common = Bit::CountCommon(left, right);
      const idx_t all = Bit::BitCount(left) + Bit::BitCount(right) - common;
      return all == 0
               ? 0.0
               : static_cast<double>(common) / static_cast<double>(all);
    });
}

ScalarFunction DistanceOf(const LogicalType& type, const LogicalType& result,
                          scalar_function_t function) {
  ScalarFunction distance({}, result, std::move(function));
  distance.GetSignature().AddParameter("s1", type).AddParameter("s2", type);
  return distance;
}

ScalarFunctionSet TextDistances(const LogicalType& result,
                                const scalar_function_t& function) {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    set.AddFunction(DistanceOf(type, result, function));
  }
  return set;
}

void AddCosts(ScalarFunction& distance) {
  distance.GetSignature()
    .AddParameter("ins_cost", LogicalType::BIGINT)
    .AddParameter("del_cost", LogicalType::BIGINT)
    .AddParameter("sub_cost", LogicalType::BIGINT);
  distance.SetFallible();
}

ScalarFunctionSet WithCutoffs(const LogicalType& result,
                              const scalar_function_t& function) {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    auto score = DistanceOf(type, result, function);
    set.AddFunction(score);
    score.GetSignature().AddParameter("score_cutoff", result);
    set.AddFunction(std::move(score));
  }
  return set;
}

ScalarFunctionSet LengthChecked(const LogicalType& result,
                                const scalar_function_t& text,
                                const scalar_function_t& bits) {
  ScalarFunctionSet set;
  for (const auto& type :
       {LogicalType::VARCHAR, LogicalType::BLOB, LogicalType::BIT}) {
    auto distance =
      DistanceOf(type, result, type == LogicalType::BIT ? bits : text);
    distance.SetFallible();
    set.AddFunction(std::move(distance));
  }
  return set;
}

}  // namespace

ScalarFunctionSet LevenshteinFun::GetFunctions() {
  auto set = TextDistances(LogicalType::BIGINT,
                           EditDistance<irs::EditMetric::Levenshtein>);
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    auto distance = DistanceOf(type, LogicalType::BIGINT, WeightedLevenshtein);
    AddCosts(distance);
    set.AddFunction(std::move(distance));
  }
  return set;
}

ScalarFunctionSet LevenshteinLessEqualFun::GetFunctions() {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    auto distance = DistanceOf(type, LogicalType::BIGINT,
                               EditDistance<irs::EditMetric::Levenshtein>);
    distance.GetSignature().AddParameter("max_d", LogicalType::BIGINT);
    set.AddFunction(std::move(distance));
    auto weighted = DistanceOf(type, LogicalType::BIGINT, WeightedLevenshtein);
    AddCosts(weighted);
    weighted.GetSignature().AddParameter("max_d", LogicalType::BIGINT);
    set.AddFunction(std::move(weighted));
  }
  return set;
}

ScalarFunctionSet DamerauLevenshteinFun::GetFunctions() {
  return TextDistances(LogicalType::BIGINT,
                       EditDistance<irs::EditMetric::DamerauLevenshtein>);
}

ScalarFunctionSet EditdistanceratioFun::GetFunctions() {
  return TextDistances(LogicalType::DOUBLE,
                       EditScore<Ratio<irs::EditMetric::Levenshtein, 1>>);
}

ScalarFunctionSet StringsimilarityratioFun::GetFunctions() {
  return TextDistances(LogicalType::DOUBLE,
                       EditScore<Ratio<irs::EditMetric::Indel, 1>>);
}

ScalarFunctionSet RapidfuzzRatioFun::GetFunctions() {
  return WithCutoffs(LogicalType::DOUBLE,
                     EditScore<Ratio<irs::EditMetric::Indel, 100>>);
}

ScalarFunctionSet RapidfuzzOsaDistanceFun::GetFunctions() {
  return WithCutoffs(LogicalType::BIGINT,
                     EditDistance<irs::EditMetric::OptimalAlignment>);
}

ScalarFunctionSet RapidfuzzLcsSeqSimilarityFun::GetFunctions() {
  return WithCutoffs(LogicalType::BIGINT, EditScore<CommonCharacters>);
}

ScalarFunctionSet JaroSimilarityFun::GetFunctions() {
  return WithCutoffs(LogicalType::DOUBLE, Jaro<irs::JaroMetric::Jaro>);
}

ScalarFunctionSet JaroWinklerSimilarityFun::GetFunctions() {
  return WithCutoffs(LogicalType::DOUBLE, Jaro<irs::JaroMetric::JaroWinkler>);
}

ScalarFunctionSet HammingFun::GetFunctions() {
  return LengthChecked(LogicalType::BIGINT, Hamming, HammingBits);
}

ScalarFunctionSet JaccardFun::GetFunctions() {
  return LengthChecked(LogicalType::DOUBLE, Jaccard, JaccardBits);
}

}  // namespace duckdb
