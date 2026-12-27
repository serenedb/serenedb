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

#include <algorithm>
#include <iterator>
#include <utility>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static idx_t RowsOfSource(Pipeline& pipeline) {
  const auto source = pipeline.GetSource();
  if (!source || source->type != PhysicalOperatorType::TABLE_SCAN) {
    return 0;
  }
  const auto& scan = downCast<PhysicalTableScan>(*source);
  const auto cardinality = scan.function.cardinality;
  const auto statistics =
    cardinality ? cardinality(pipeline.GetClientContext(), scan.bind_data.get())
                : nullptr;
  return statistics && statistics->has_max_cardinality
           ? statistics->max_cardinality
           : 0;
}

void StringReferenceLimits::Find(Pipeline& pipeline) {
  auto& context = pipeline.GetClientContext();
  auto& executor = Executor::Get(context);
  memory = memory_state.GetFairShare(context, executor.GetTotalPipelines());
  for (const auto& other : executor.GetPipelines()) {
    if (other->GetSink() == pipeline.GetSink()) {
      table_rows += RowsOfSource(*other);
    }
  }
  if (table_rows == 0) {
    table_rows = RowsOfSource(pipeline);
  }
}

bool StringReferenceLimits::AllRowsFit(Pipeline& pipeline,
                                       const double rows_per_scanned_row,
                                       const idx_t row_size) {
  std::call_once(once, [&] { Find(pipeline); });
  return double(table_rows) * rows_per_scanned_row * double(row_size) <=
         double(memory);
}

static std::shared_ptr<const CachedTexts> TextsOf(const Vector& vector) {
  if (vector.GetType().InternalType() != PhysicalType::VARCHAR ||
      vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return nullptr;
  }
  return downCast<DictionaryBuffer>(vector.Buffer())
    .GetEntry()
    .cached_texts.lock();
}

void StringReferences::Enable(TupleDataChunkState& chunk_state,
                              const TupleDataLayout& layout,
                              StringReferenceLimits& limits_p,
                              const optional_ptr<Pipeline> pipeline_p) {
  if (layout.AllConstant() || !pipeline_p) {
    return;
  }
  limits = limits_p;
  pipeline = pipeline_p;
  row_width = layout.GetRowWidth();
  chunk_state.string_references = this;
}

bool StringReferences::MayRefer(const DataChunk& chunk) {
  std::shared_ptr<const CachedTexts> first;
  idx_t row_size = row_width;
  for (const auto& vector : chunk.data) {
    if (const auto texts = TextsOf(vector)) {
      first = first ? first : texts;
      row_size += texts->mean_length;
    }
  }
  if (!first) {
    return false;
  }
  if (current_block != first.get()) {
    current_block = first.get();
    may_refer = limits->AllRowsFit(
      *pipeline,
      scanned_rows == 0 ? 1.0 : double(added_rows) / double(scanned_rows),
      row_size);
    scanned_rows += first->row_count;
  }
  return may_refer;
}

bool StringReferences::TryRefer(const DataChunk& chunk,
                                const std::vector<column_t>& columns,
                                const idx_t rows) {
  added_rows += rows;
  std::vector<std::shared_ptr<const CachedTexts>> added;
  idx_t added_size = 0;
  idx_t chunk_size = 0;
  idx_t block_size = 0;
  for (const auto column : columns) {
    const auto& vector = chunk.data[column];
    if (TypeIsConstantSize(vector.GetType().InternalType())) {
      continue;
    }
    auto texts = TextsOf(vector);
    if (!texts) {
      return false;
    }
    const auto copied_length =
      texts->mean_length > string_t::INLINE_LENGTH ? texts->mean_length : 0;
    chunk_size += rows * copied_length;
    block_size +=
      std::min(rows * texts->VectorCount() * copied_length, texts->cached_size);
    if (!dictionaries.contains(texts)) {
      added_size += texts->cached_size;
      added.push_back(std::move(texts));
    }
  }
  const auto expected_size = text_size + block_size;
  text_size += chunk_size;
  if (!added.empty()) {
    if (!MayRefer(chunk) || held_size + added_size > 2 * expected_size) {
      return false;
    }
    may_refer = GlobalObjectCache::Get().TryHold(added_size);
    if (!may_refer) {
      return false;
    }
    dictionaries.insert(std::make_move_iterator(added.begin()),
                        std::make_move_iterator(added.end()));
    held_size += added_size;
  }
  referred_size += chunk_size;
  return true;
}

void StringReferences::Combine(StringReferences& other) {
  dictionaries.merge(other.dictionaries);
  held_size += std::exchange(other.held_size, 0);
  other.Clear();
}

void StringReferences::Clear() {
  dictionaries.clear();
  GlobalObjectCache::Get().Release(std::exchange(held_size, 0));
  referred_size = 0;
  text_size = 0;
}

}  // namespace duckdb
