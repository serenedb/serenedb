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

#include "iresearch/common/types/row/string_references.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <utility>

#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static const CachedTexts* TextsOf(const Vector& vector) {
  if (vector.GetType().InternalType() != PhysicalType::VARCHAR ||
      vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return nullptr;
  }
  return downCast<DictionaryBuffer>(vector.Buffer())
    .GetEntry()
    .cached_texts.get();
}

static idx_t RowsOfSource(ClientContext& context, Pipeline& pipeline) {
  const auto source = pipeline.GetSource();
  if (!source || source->type != PhysicalOperatorType::TABLE_SCAN) {
    return 0;
  }
  const auto& scan = downCast<PhysicalTableScan>(*source);
  const auto cardinality = scan.function.cardinality;
  const auto statistics =
    cardinality ? cardinality(context, scan.bind_data.get()) : nullptr;
  return statistics && statistics->has_max_cardinality
           ? statistics->max_cardinality
           : 0;
}

void StringReferenceLimits::Find(Pipeline& pipeline) {
  std::call_once(once, [&] {
    auto& executor = Executor::Get(context);
    memory = memory_state.GetFairShare(context, executor.GetTotalPipelines());
    for (const auto& other : executor.GetPipelines()) {
      if (other->GetSink() == pipeline.GetSink()) {
        table_rows += RowsOfSource(context, *other);
      }
    }
    if (table_rows == 0) {
      table_rows = RowsOfSource(context, pipeline);
    }
  });
}

void StringReferences::SetLimits(StringReferenceLimits& limits_p,
                                 const optional_ptr<Pipeline> pipeline_p,
                                 const idx_t threads_p,
                                 const idx_t row_width_p) {
  limits = limits_p;
  pipeline = pipeline_p;
  threads = threads_p;
  row_width = row_width_p;
}

bool StringReferences::Holds(const DataChunk& chunk,
                             const std::vector<column_t>& columns) const {
  return absl::c_all_of(columns, [&](const column_t column) {
    const auto& vector = chunk.data[column];
    if (TypeIsConstantSize(vector.GetType().InternalType())) {
      return true;
    }
    const auto texts = TextsOf(vector);
    return texts && IsHeld(column, *texts);
  });
}

bool StringReferences::MayRefer(const DataChunk& chunk) {
  const auto first = absl::c_find_if(chunk.data, TextsOf);
  if (first == chunk.data.end()) {
    return false;
  }
  const auto& texts = *TextsOf(*first);
  if (texts.dictionary == block) {
    return may_refer;
  }
  if (!block) {
    limits->Find(*pipeline);
    memory = limits->memory / threads;
    table_rows = limits->table_rows / threads;
  }
  scanned_rows += block_rows;
  block_rows = texts.rows;
  block = texts.dictionary;
  idx_t bytes_per_row = row_width;
  for (const auto& vector : chunk.data) {
    if (const auto column_texts = TextsOf(vector)) {
      bytes_per_row += column_texts->text_length;
    }
  }
  const auto added_per_scanned_row =
    scanned_rows == 0
      ? 1.0
      : static_cast<double>(added_rows) / static_cast<double>(scanned_rows);
  const auto expected_rows =
    static_cast<double>(table_rows) * added_per_scanned_row;
  may_refer = expected_rows * static_cast<double>(bytes_per_row) <=
              static_cast<double>(memory);
  return may_refer;
}

bool StringReferences::TryHold(const DataChunk& chunk,
                               const std::vector<column_t>& columns,
                               const idx_t text_size) {
  idx_t expected_size = 0;
  idx_t added_size = 0;
  const auto held_before = dictionaries.size();
  latest.resize(chunk.ColumnCount());
  const auto can_refer = absl::c_all_of(columns, [&](const column_t column) {
    const auto& vector = chunk.data[column];
    if (TypeIsConstantSize(vector.GetType().InternalType())) {
      return true;
    }
    const auto texts = TextsOf(vector);
    if (!texts) {
      return false;
    }
    if (!IsHeld(column, *texts)) {
      expected_size += texts->bytes_per_vector;
      added_size += texts->size;
      dictionaries.push_back(texts->owner.lock());
    }
    return IsHeld(column, *texts) || dictionaries.back();
  });
  const auto uses_enough =
    text_size >= expected_size && size <= 2 * (referred_size + copied_size);
  if (can_refer && uses_enough) {
    may_refer = GlobalObjectCache::Get().TryHold(added_size);
    if (may_refer) {
      size += added_size;
      for (const auto column : columns) {
        if (const auto texts = TextsOf(chunk.data[column])) {
          latest[column] = texts->dictionary;
        }
      }
      return true;
    }
  }
  dictionaries.resize(held_before);
  copied_size += text_size;
  return false;
}

void StringReferences::Absorb(StringReferences& other) {
  if (other.Empty()) {
    return;
  }
  dictionaries.insert(dictionaries.end(),
                      std::make_move_iterator(other.dictionaries.begin()),
                      std::make_move_iterator(other.dictionaries.end()));
  size += std::exchange(other.size, 0);
  referred_size += other.referred_size;
  other.Clear();
}

void StringReferences::Clear() {
  dictionaries.clear();
  latest.clear();
  GlobalObjectCache::Get().Release(size);
  size = 0;
  referred_size = 0;
  copied_size = 0;
}

}  // namespace duckdb
