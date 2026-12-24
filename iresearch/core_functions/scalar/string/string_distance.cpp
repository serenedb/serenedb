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

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/selection_mask.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar/distance_check.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/simd.hpp"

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
using Distances = std::array<int64_t, STANDARD_VECTOR_SIZE>;

[[noreturn]] IRS_NO_INLINE void ThrowInvalidInput(std::string_view message) {
  throw InvalidInputException(std::string{message});
}

template<typename OnNull, typename F>
void WithValidRows(DataChunk& args, ExpressionState& state, idx_t strict,
                   OnNull&& on_null, F&& compute) {
  const idx_t count = args.size();
  Arguments arguments;
  bool nulls = false;
  for (idx_t i = 0; i < args.ColumnCount(); ++i) {
    args.data[i].ToUnifiedFormat(arguments[i]);
    nulls |= i < strict && arguments[i].validity.CanHaveNull();
  }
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
      on_null(row);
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

ValidityMask& MakeFlat(Vector& result, idx_t count) {
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto& validity = FlatVector::ValidityMutable(result);
  validity.Reset(count);
  return validity;
}

template<typename F>
void WithBatch(DataChunk& args, ExpressionState& state, Vector& result,
               idx_t strict, F&& compute) {
  auto& validity = MakeFlat(result, args.size());
  WithValidRows(
    args, state, strict, [&](idx_t row) { validity.SetInvalid(row); },
    std::forward<F>(compute));
}

template<typename F>
void ForEachRow(const irs::DistanceBatch& batch, F&& f) {
  for (size_t i = 0; i < batch.count; ++i) {
    f(batch.RowAt(i));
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

template<bool kPostgres = false>
const uint64_t* ReadLimits(const irs::DistanceBatch& batch,
                           const UnifiedVectorFormat* max, Limits& limits) {
  if (!max) {
    return nullptr;
  }
  ForEachRow(batch, [&](idx_t row) {
    const auto limit = ValueAt<int64_t>(*max, row);
    if (!kPostgres && limit && *limit < 0) {
      ThrowInvalidInput(kNegativeMax);
    }
    const bool is_limited =
      limit && *limit >= 0 &&
      !(kPostgres && (batch.a[row].Empty() || batch.b[row].Empty()));
    limits[row] = is_limited ? static_cast<uint64_t>(*limit) : kNoLimit;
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
    const bool only_replaces = costs.insertion == irs::kNotAllowed &&
                               costs.deletion == irs::kNotAllowed &&
                               costs.substitution != irs::kNotAllowed;
    ForEachRow(batch, [&](idx_t row) {
      if (distances[row] == irs::kImpossible) {
        ThrowInvalidInput(only_replaces ? kHammingUnequal : kUnreachable);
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

double SimilarityOf(int64_t distance, int64_t largest) {
  return largest == 0
           ? 1
           : 1 - static_cast<double>(distance) / static_cast<double>(largest);
}

int64_t FarthestWithin(int64_t largest, double bound, bool strict) {
  const auto is_within = [&](double similarity) {
    return strict ? similarity > bound : similarity >= bound;
  };
  if (!is_within(1)) {
    return -1;
  }
  if (is_within(0) || largest == 0) {
    return largest;
  }
  constexpr double kRoundingLoss = 0x1p-50;
  auto farthest = static_cast<int64_t>(static_cast<double>(largest) *
                                       (1 - bound + kRoundingLoss));
  while (!is_within(SimilarityOf(farthest, largest))) {
    --farthest;
  }
  return farthest;
}

template<typename Measure>
Distances LargestDistances(const Measure& measure,
                           const irs::DistanceBatch& batch) {
  const Lengths a{batch.unit, batch.a};
  const Lengths b{batch.unit, batch.b};
  const bool scattered = batch.IsScattered();
  Distances largest;
  for (size_t i = 0; i < batch.count; ++i) {
    if (scattered) {
      batch.PrefetchAhead(i);
    }
    const idx_t row = batch.RowAt(i);
    largest[row] = measure.Largest(a[row], b[row]);
  }
  return largest;
}

template<typename Measure>
void ComputeSimilarities(const Measure& measure,
                         const irs::DistanceBatch& batch,
                         const UnifiedVectorFormat* min, double* similarities) {
  const Distances largest = LargestDistances(measure, batch);
  Distances farthest;
  Limits limits;
  ForEachRow(batch, [&](idx_t row) {
    const auto least = min ? ValueAt<double>(*min, row) : std::nullopt;
    farthest[row] =
      least ? FarthestWithin(largest[row], *least, false) : largest[row];
    limits[row] = static_cast<uint64_t>(std::max<int64_t>(farthest[row], 0));
  });
  Distances distances;
  measure.Compute(batch, min ? limits.data() : nullptr, distances.data());
  ForEachRow(batch, [&](idx_t row) {
    similarities[row] = distances[row] <= farthest[row]
                          ? SimilarityOf(distances[row], largest[row])
                          : 0;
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

enum class CheckedKernel : uint8_t {
  Edits,
  Alignment,
  Jaro,
  JaroWinkler,
};

struct CheckedMeasure {
  std::string_view stem;
  CheckedKernel kernel;
  irs::EditCosts costs = {};
};

constexpr CheckedMeasure kCheckedMeasures[] = {
  {.stem = "levenshtein",
   .kernel = CheckedKernel::Edits,
   .costs = irs::kLevenshtein},
  {.stem = "damerau_levenshtein",
   .kernel = CheckedKernel::Edits,
   .costs = irs::kDamerauLevenshtein},
  {.stem = "lcs", .kernel = CheckedKernel::Edits, .costs = irs::kLcs},
  {.stem = "osa",
   .kernel = CheckedKernel::Alignment,
   .costs = irs::kDamerauLevenshtein},
  {.stem = "jaro", .kernel = CheckedKernel::Jaro},
  {.stem = "jaro_winkler", .kernel = CheckedKernel::JaroWinkler},
};

struct CheckedFunction {
  const CheckedMeasure* measure = nullptr;
  bool similarity = false;

  bool operator==(const CheckedFunction&) const = default;

  std::string Name() const {
    return absl::StrCat(measure->stem, similarity ? "_similarity" : "_distance");
  }
};

template<typename F>
const CheckedMeasure* FindMeasure(F&& matches) {
  const auto* const found = absl::c_find_if(kCheckedMeasures, matches);
  return found == std::end(kCheckedMeasures) ? nullptr : found;
}

CheckedFunction ParseCheckedFunction(std::string_view name) {
  const bool similarity = absl::ConsumeSuffix(&name, "_similarity");
  if (!similarity && !absl::ConsumeSuffix(&name, "_distance")) {
    return {};
  }
  return {
    .measure = FindMeasure(
      [&](const CheckedMeasure& measure) { return measure.stem == name; }),
    .similarity = similarity,
  };
}

struct DistanceCheckData final : FunctionData {
  DistanceCheckData(const CheckedFunction& checked, ExpressionType type)
    : function{checked}, comparison{type} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<DistanceCheckData>(function, comparison);
  }

  bool Equals(const FunctionData& other) const final {
    const auto& check = other.Cast<DistanceCheckData>();
    return function == check.function && comparison == check.comparison;
  }

  CheckedFunction function;
  ExpressionType comparison;
};

struct Condition {
  irs::CheckKind kind;
  bool strict;
  bool negated;

  explicit Condition(const DistanceCheckData& check) {
    const auto closer = check.function.similarity
                          ? FlipComparisonExpression(check.comparison)
                          : check.comparison;
    const auto is_any = [&](auto... types) { return ((closer == types) || ...); };
    using enum ExpressionType;
    kind = is_any(COMPARE_EQUAL, COMPARE_NOTEQUAL) ? irs::CheckKind::Equal
                                                   : irs::CheckKind::AsClose;
    strict = is_any(COMPARE_LESSTHAN, COMPARE_GREATERTHANOREQUALTO);
    negated = is_any(COMPARE_NOTEQUAL, COMPARE_GREATERTHAN,
                     COMPARE_GREATERTHANOREQUALTO);
  }

  int64_t Reach(int64_t floor, bool whole) const {
    return kind == irs::CheckKind::Equal ? (whole ? floor : -1)
                                         : floor - int64_t{strict && whole};
  }

  int64_t Reach(double bound) const {
    if (bound < 0) {
      return -1;
    }
    if (!(bound < static_cast<double>(kUnreached))) {
      return kUnreached;
    }
    const auto floor = static_cast<int64_t>(bound);
    return Reach(floor, static_cast<double>(floor) == bound);
  }

  int64_t ReachOfSimilarity(int64_t largest, double bound) const {
    if (kind == irs::CheckKind::AsClose) {
      return FarthestWithin(largest, bound, strict);
    }
    const int64_t farthest = FarthestWithin(largest, bound, false);
    return farthest >= 0 && SimilarityOf(farthest, largest) == bound ? farthest
                                                                     : -1;
  }

  static constexpr int64_t kUnreached = int64_t{1} << 62;
};

template<typename T, typename Bound, typename F>
void ReadBounds(const DataChunk& args, const irs::DistanceBatch& batch,
                const UnifiedVectorFormat& given, Bound* bounds, F&& convert) {
  const auto* const values = UnifiedVectorFormat::GetData<T>(given);
  if (args.data[kStrings].GetVectorType() == VectorType::CONSTANT_VECTOR) {
    std::fill_n(bounds, args.size(), convert(values[0]));
    return;
  }
  ForEachRow(batch, [&](idx_t row) {
    bounds[row] = convert(values[given.sel->get_index(row)]);
  });
}

void ReadReaches(const DataChunk& args, const irs::DistanceBatch& batch,
                 const UnifiedVectorFormat& given, const Condition& condition,
                 int64_t* reaches) {
  const auto& type = args.data[kStrings].GetType();
  if (type.id() == LogicalTypeId::BIGINT) {
    ReadBounds<int64_t>(args, batch, given, reaches, [&](int64_t bound) {
      return condition.Reach(std::max<int64_t>(bound, -1), true);
    });
    return;
  }
  if (type.id() == LogicalTypeId::DOUBLE) {
    ReadBounds<double>(args, batch, given, reaches,
                       [&](double bound) { return condition.Reach(bound); });
    return;
  }
  const uint64_t unit =
    Hugeint::POWERS_OF_TEN[DecimalType::GetScale(type)].lower;
  const auto reach = [&](auto scaled) {
    const auto floor = scaled / unit;
    return floor < static_cast<uint64_t>(Condition::kUnreached)
             ? condition.Reach(static_cast<int64_t>(floor),
                               floor * unit == scaled)
             : Condition::kUnreached;
  };
  ReadBounds<hugeint_t>(
    args, batch, given, reaches, [&](const hugeint_t& bound) -> int64_t {
      if (bound.upper == 0) [[likely]] {
        return reach(bound.lower);
      }
      return bound.upper < 0
               ? -1
               : reach(absl::MakeUint128(static_cast<uint64_t>(bound.upper),
                                         bound.lower));
    });
}

template<typename OnNull>
void ComputeAnswers(DataChunk& args, ExpressionState& state, bool* answers,
                    OnNull&& on_null) {
  const auto& check = state.expr.Cast<BoundFunctionExpression>()
                        .BindInfo()
                        ->Cast<DistanceCheckData>();
  const Condition condition{check};
  const auto& measure = *check.function.measure;
  WithValidRows(
    args, state, kStrings + 1,
    [&](idx_t row) {
      answers[row] = false;
      on_null(row);
    },
    [&](const irs::DistanceBatch& batch, const Arguments& arguments) {
      const auto& given = arguments[kStrings];
      if (measure.kernel == CheckedKernel::Jaro ||
          measure.kernel == CheckedKernel::JaroWinkler) {
        std::array<double, STANDARD_VECTOR_SIZE> bounds;
        ReadBounds<double>(
          args, batch, given, bounds.data(), [&](double bound) {
            return condition.strict
                     ? std::nextafter(bound,
                                      std::numeric_limits<double>::infinity())
                     : bound;
          });
        irs::CheckJaroSimilarities(measure.kernel == CheckedKernel::Jaro
                                     ? irs::JaroMetric::Jaro
                                     : irs::JaroMetric::JaroWinkler,
                                   batch,
                                   {.bounds = bounds.data(),
                                    .kind = condition.kind,
                                    .negated = condition.negated,
                                    .answers = answers});
        return;
      }
      Distances reaches;
      if (check.function.similarity) {
        reaches = LargestDistances(Edits{measure.costs}, batch);
        ForEachRow(batch, [&](idx_t row) {
          reaches[row] = condition.ReachOfSimilarity(
            reaches[row], *ValueAt<double>(given, row));
        });
      } else {
        ReadReaches(args, batch, given, condition, reaches.data());
      }
      const irs::DistanceCheck<int64_t> distances{
        .bounds = reaches.data(),
        .kind = condition.kind,
        .negated = condition.negated,
        .answers = answers,
      };
      if (measure.kernel == CheckedKernel::Alignment) {
        irs::CheckAlignmentDistances(batch, distances);
      } else {
        irs::CheckEditDistances(measure.costs, batch, distances);
      }
    });
}

void CheckDistances(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& validity = MakeFlat(result, args.size());
  ComputeAnswers(args, state, FlatVector::GetDataMutable<bool>(result),
                 [&](idx_t row) { validity.SetInvalid(row); });
}

idx_t SelectClose(DataChunk& args, ExpressionState& state,
                  optional_ptr<const SelectionVector> sel,
                  optional_ptr<SelectionVector> true_sel,
                  optional_ptr<SelectionVector> false_sel) {
  using Bools = irs::simd::U8x64;
  std::array<bool, STANDARD_VECTOR_SIZE> answers;
  ComputeAnswers(args, state, answers.data(), [](idx_t) {});
  std::array<uint64_t, STANDARD_VECTOR_SIZE / sizeof(Bools)> accepted;
  const idx_t count = args.size();
  for (idx_t word = 0; word * sizeof(Bools) < count; ++word) {
    accepted[word] = irs::simd::MoveMask(
      irs::simd::Load<Bools>(answers.data() + word * sizeof(Bools)) != 0);
  }
  return SplitSelection(accepted.data(), count, sel, *true_sel, false_sel);
}

std::string CheckToString(FunctionToStringInput& input) {
  const auto& check = input.bind_data->Cast<DistanceCheckData>();
  const std::string bound = input.GetChild(kStrings).ToString();
  return absl::StrCat("(", check.function.Name(), "(",
                      input.GetChild(0).ToString(), ", ",
                      input.GetChild(1).ToString(), ", ",
                      check.function.similarity ? "min" : "max", " := ", bound,
                      ") ", ExpressionTypeToOperator(check.comparison), " ",
                      bound, ")");
}

std::unique_ptr<ParsedExpression> UnbindCheck(FunctionUnbindInput& input) {
  const auto& check = input.expression.BindInfo()->Cast<DistanceCheckData>();
  auto bound = std::move(input.children[kStrings]);
  input.children.pop_back();
  return std::make_unique<ComparisonExpression>(
    check.comparison,
    std::make_unique<FunctionExpression>(Identifier{check.function.Name()},
                                         std::move(input.children)),
    std::move(bound));
}

std::unique_ptr<FunctionData> BindCheck(BindScalarFunctionInput&) {
  throw BinderException("%s is for internal use only", DistanceCheckFun::Name);
}

void SerializeCheck(Serializer& serializer,
                    const optional_ptr<FunctionData> bind_data,
                    const BoundScalarFunction&) {
  const auto& check = bind_data->Cast<DistanceCheckData>();
  serializer.WriteProperty(200, "function_name", check.function.Name());
  serializer.WriteProperty(201, "comparison_type", check.comparison);
}

std::unique_ptr<FunctionData> DeserializeCheck(Deserializer& deserializer,
                                               BoundScalarFunction&) {
  const auto name = deserializer.ReadProperty<std::string>(200, "function_name");
  const auto comparison =
    deserializer.ReadProperty<ExpressionType>(201, "comparison_type");
  return std::make_unique<DistanceCheckData>(ParseCheckedFunction(name),
                                             comparison);
}

ScalarFunction MakeDistanceCheck(std::vector<LogicalType> arguments) {
  ScalarFunction function(DistanceCheckFun::Name, std::move(arguments),
                          LogicalType::BOOLEAN, CheckDistances, BindCheck);
  function.SetSelectCallback(SelectClose);
  function.SetUnbindCallback(UnbindCheck);
  function.SetToStringCallback(CheckToString);
  function.SetSerializeCallback(SerializeCheck);
  function.SetDeserializeCallback(DeserializeCheck);
  return function;
}

bool IsConstant(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
}

CheckedFunction CheckedFunctionOf(const BoundFunctionExpression& call) {
  const auto& children = call.GetChildren();
  const std::string_view name =
    call.Function().GetName().GetIdentifierName();
  const bool is_levenshtein = name == "levenshtein" || name == "editdist3";
  const bool has_costs =
    name == "edit_distance" || name == "edit_similarity" ||
    (is_levenshtein && children.size() == kPostgresEndCost);
  const auto function = [&] {
    if (!has_costs) {
      return ParseCheckedFunction(
        is_levenshtein                  ? "levenshtein_distance"
        : name == "damerau_levenshtein" ? "damerau_levenshtein_distance"
                                        : name);
    }
    const auto* const costs =
      call.BindInfo()
        ? irs::NamedCosts(call.BindInfo()->Cast<EditCostsData>().costs)
        : nullptr;
    return CheckedFunction{
      .measure = FindMeasure([&](const CheckedMeasure& measure) {
        return measure.kernel == CheckedKernel::Edits && costs &&
               measure.costs == *costs;
      }),
      .similarity = name == "edit_similarity",
    };
  }();
  const bool takes_limit =
    children.size() == kStrings + 1 || children.size() == kMaxArguments;
  if (!function.measure || !takes_limit) {
    return function;
  }
  const auto& limit = *children[kStrings];
  return IsConstant(limit) &&
             limit.Cast<BoundConstantExpression>().GetValue().IsNull()
           ? function
           : CheckedFunction{};
}

bool HoldsEveryDistance(const LogicalType& type) {
  return type.id() == LogicalTypeId::DOUBLE ||
         (type.id() == LogicalTypeId::DECIMAL &&
          DecimalType::GetWidth(type) - DecimalType::GetScale(type) >=
            std::numeric_limits<int64_t>::digits10 + 1);
}

std::unique_ptr<Expression> TryCheck(ExpressionType comparison,
                                     std::unique_ptr<Expression>& side,
                                     std::unique_ptr<Expression>& bound) {
  const bool is_cast = BoundCastExpression::IsCast(*side) &&
                       HoldsEveryDistance(side->GetReturnType());
  auto& expr = is_cast ? *BoundCastExpression::ChildMutable(
                           side->Cast<BoundFunctionExpression>())
                       : *side;
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      bound->IsVolatile()) {
    return nullptr;
  }
  auto& call = expr.Cast<BoundFunctionExpression>();
  const auto function = CheckedFunctionOf(call);
  if (!function.measure || (is_cast && function.similarity)) {
    return nullptr;
  }
  auto& strings = call.GetChildrenMutable();
  const bool one_column = IsConstant(*strings[0]) != IsConstant(*strings[1]);
  if (one_column && !IsConstant(*bound)) {
    return nullptr;
  }
  std::vector<std::unique_ptr<Expression>> children;
  std::vector<LogicalType> types;
  for (auto* child : {&strings[0], &strings[1], &bound}) {
    types.push_back((*child)->GetReturnType());
    children.push_back(std::move(*child));
  }
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction{MakeDistanceCheck(std::move(types))},
    std::move(children),
    std::make_unique<DistanceCheckData>(function, comparison));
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

ScalarFunction DistanceCheckFun::GetFunction() {
  auto function = MakeDistanceCheck({});
  function.GetSignature().AddArgs("args", LogicalType::ANY);
  return function;
}

std::unique_ptr<Expression> DistanceCheck::TryCreate(
  BoundFunctionExpression& comparison) {
  using enum ExpressionType;
  const auto type = comparison.GetExpressionType();
  if (type != COMPARE_EQUAL && type != COMPARE_NOTEQUAL &&
      type != COMPARE_LESSTHAN && type != COMPARE_LESSTHANOREQUALTO &&
      type != COMPARE_GREATERTHAN && type != COMPARE_GREATERTHANOREQUALTO) {
    return nullptr;
  }
  auto& left = BoundComparisonExpression::LeftMutable(comparison);
  auto& right = BoundComparisonExpression::RightMutable(comparison);
  auto check = TryCheck(type, left, right);
  return check ? std::move(check)
               : TryCheck(FlipComparisonExpression(type), right, left);
}

}  // namespace duckdb
