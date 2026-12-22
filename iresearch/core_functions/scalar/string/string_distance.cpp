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

#include <array>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/execution/expression_executor_state.hpp"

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

constexpr idx_t kMaxArguments = 3;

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

template<irs::EditMetric kMetric>
void EditDistance(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result,
            [&](const irs::DistanceBatch& batch, const Arguments&) {
              irs::EditDistances(kMetric, batch, nullptr,
                                 FlatVector::GetDataMutable<int64_t>(result));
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
        const auto* values = UnifiedVectorFormat::GetData<double>(arguments[2]);
        ForEachRow(batch, [&](idx_t row) {
          cutoffs[row] = values[arguments[2].sel->get_index(row)];
        });
      }
      irs::JaroSimilarities(kMetric, batch, limited ? cutoffs.data() : nullptr,
                            FlatVector::GetDataMutable<double>(result));
    });
}

[[noreturn]] IRS_NO_INLINE void ThrowInvalidLength(std::string_view message) {
  throw InvalidInputException(std::string{message});
}

void Hamming(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result,
            [&](const irs::DistanceBatch& batch, const Arguments&) {
              auto* distances = FlatVector::GetDataMutable<int64_t>(result);
              irs::HammingDistances(batch, distances);
              ForEachRow(batch, [&](idx_t row) {
                if (distances[row] == irs::kDifferentLengths) {
                  ThrowInvalidLength(kHammingUnequal);
                }
                if (batch.a[row].Empty()) {
                  ThrowInvalidLength(kHammingEmpty);
                }
              });
            });
}

void Jaccard(DataChunk& args, ExpressionState& state, Vector& result) {
  WithBatch(args, state, result,
            [&](const irs::DistanceBatch& batch, const Arguments&) {
              ForEachRow(batch, [&](idx_t row) {
                if (batch.a[row].Empty() || batch.b[row].Empty()) {
                  ThrowInvalidLength(kJaccardEmpty);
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
        ThrowInvalidLength(kHammingUnequal);
      }
      if (Bit::BitLength(left) == 0) {
        ThrowInvalidLength(kHammingEmpty);
      }
      return static_cast<int64_t>(Bit::CountDifferent(left, right));
    });
}

void JaccardBits(DataChunk& args, ExpressionState&, Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, double>(
    args.data[0], args.data[1], result,
    [](const string_t& left, const string_t& right) {
      if (Bit::BitLength(left) != Bit::BitLength(right)) {
        ThrowInvalidLength(kJaccardUnequal);
      }
      if (Bit::BitLength(left) == 0) {
        ThrowInvalidLength(kJaccardEmpty);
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

ScalarFunctionSet JaroSimilarities(const scalar_function_t& function) {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    auto similarity = DistanceOf(type, LogicalType::DOUBLE, function);
    set.AddFunction(similarity);
    similarity.GetSignature().AddParameter("score_cutoff", LogicalType::DOUBLE);
    set.AddFunction(std::move(similarity));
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
  return TextDistances(LogicalType::BIGINT,
                       EditDistance<irs::EditMetric::Levenshtein>);
}

ScalarFunctionSet DamerauLevenshteinFun::GetFunctions() {
  return TextDistances(LogicalType::BIGINT,
                       EditDistance<irs::EditMetric::DamerauLevenshtein>);
}

ScalarFunctionSet JaroSimilarityFun::GetFunctions() {
  return JaroSimilarities(Jaro<irs::JaroMetric::Jaro>);
}

ScalarFunctionSet JaroWinklerSimilarityFun::GetFunctions() {
  return JaroSimilarities(Jaro<irs::JaroMetric::JaroWinkler>);
}

ScalarFunctionSet HammingFun::GetFunctions() {
  return LengthChecked(LogicalType::BIGINT, Hamming, HammingBits);
}

ScalarFunctionSet JaccardFun::GetFunctions() {
  return LengthChecked(LogicalType::DOUBLE, Jaccard, JaccardBits);
}

}  // namespace duckdb
