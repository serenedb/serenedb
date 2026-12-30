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

#include "server/execution/group_runs.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <type_traits>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/execution/run_starts.hpp"

namespace duckdb {
namespace {

template<typename T>
IRS_NO_INLINE void MarkRunStarts(const UnifiedVectorFormat& format, idx_t count,
                                 validity_t starts[]) {
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  const bool nullable = format.validity.CanHaveNull();
  if (!format.sel->IsSet() && (std::is_integral_v<T> || !nullable)) {
    MarkRunStarts(data, format.validity, count, starts);
    return;
  }
  T values[STANDARD_VECTOR_SIZE];
  for (idx_t row = 0; row < count; row++) {
    const auto index = format.sel->get_index(row);
    values[row] = std::is_integral_v<T> || format.validity.RowIsValid(index)
                    ? data[index]
                    : T();
  }
  validity_t valid[ValidityMask::STANDARD_ENTRY_COUNT] = {};
  ValidityMask validity{nullable ? valid : nullptr, STANDARD_VECTOR_SIZE};
  validity.CopySel(format.validity, *format.sel, 0, 0, count);
  MarkRunStarts(values, validity, count, starts);
}

using RunKeyAxis = IntegralTypes::With<bool, string_t>;
constexpr idx_t kMostSkipped = 8;
constexpr idx_t kLooksPerSkip = 8;
constexpr idx_t kFirstRows = ValidityMask::BITS_PER_VALUE + 1;

bool ComparesIndices(const Vector& vector) {
  if (vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return false;
  }
  if (!RunKeyAxis::Contains(vector.GetType().InternalType())) {
    return true;
  }
  const auto size = DictionaryVector::DictionarySize(vector);
  return size.IsValid() && (!DictionaryVector::DictionaryId(vector).empty() ||
                            2 * size.GetIndex() <= vector.size());
}

bool CanMarkRunStarts(const Vector& vector) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return true;
  }
  return ComparesIndices(vector)
           ? DictionaryVector::SelVector(vector).IsSet()
           : RunKeyAxis::Contains(vector.GetType().InternalType());
}

void MarkRunStarts(Vector& vector, idx_t count, validity_t starts[]) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return;
  }
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (ComparesIndices(vector)) {
    MarkRunStarts(format.sel->data(), ValidityMask{}, count, starts);
    return;
  }
  irs::Resolve<RunKeyAxis>(
    vector.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      using Stored = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
      MarkRunStarts<Stored>(format, count, starts);
    });
}

}  // namespace

bool GroupRuns::Find(DataChunk& chunk, idx_t most) {
  if (skip != 0) {
    skip--;
    return false;
  }
  const auto rows = chunk.size();
  const bool looks_first = failed != 0 && rows > kFirstRows;
  if ((looks_first && !Mark(chunk, kFirstRows, most * kFirstRows / rows)) ||
      !Mark(chunk, rows, most)) {
    failed++;
    skip = std::min(failed / kLooksPerSkip, kMostSkipped);
    return false;
  }
  failed = 0;
  return true;
}

DataChunk& GroupRuns::Reduce(DataChunk& chunk, idx_t most) {
  if (!Find(chunk, most)) {
    count = chunk.size();
    return chunk;
  }
  if (groups.ColumnCount() == 0) {
    groups.InitializeEmpty(chunk.GetTypes());
  }
  groups.Slice(chunk, starts, count);
  return groups;
}

void GroupRuns::Hash(DataChunk& chunk, const DataChunk& payload,
                     Vector& hashes) {
  const auto rows = chunk.size();
  const bool only_counts = payload.ColumnCount() == 0;
  Reduce(chunk, only_counts ? rows - rows / 8 : rows / 2).Hash(hashes);
}

bool GroupRuns::Mark(DataChunk& chunk, idx_t rows, idx_t most) {
  if (rows < 2 || !absl::c_all_of(chunk.data, CanMarkRunStarts)) {
    return false;
  }
  const auto words = ValidityMask::EntryCount(rows);
  std::fill_n(bits, words, validity_t(0));
  bits[0] = 1;
  for (auto& column : chunk.data) {
    MarkRunStarts(column, rows, bits);
    count = irs::CountBits(bits, words);
    if (count > most || count == rows) {
      return false;
    }
  }
  irs::MaterializeWords(sel_t{0}, bits, words, starts.data());
  starts.set_index(count, rows);
  return true;
}

}  // namespace duckdb
