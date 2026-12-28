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
#include "iresearch/main/client_context.hpp"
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
  memory = memory_state.GetFairShare(pipeline.GetClientContext(),
                                     pipeline.executor.GetTotalPipelines());
  for (const auto& other : pipeline.executor.GetPipelines()) {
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
  session = pipeline->GetClientContext().memory;
  row_width = layout.GetRowWidth();
  chunk_state.string_references = this;
}

bool StringReferences::EnterBlock(const DataChunk& chunk) {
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
                                const idx_t rows, const idx_t copied_size) {
  added_rows += rows;
  std::vector<std::shared_ptr<const CachedTexts>> added;
  idx_t added_size = 0;
  idx_t texts_size = 0;
  idx_t vectors = 0;
  for (const auto column : columns) {
    const auto& vector = chunk.data[column];
    if (TypeIsConstantSize(vector.GetType().InternalType())) {
      continue;
    }
    auto texts = TextsOf(vector);
    if (!texts) {
      return false;
    }
    texts_size += texts->cached_size;
    vectors = std::max(vectors, texts->VectorCount());
    if (!dictionaries.contains(texts)) {
      added_size += texts->cached_size;
      added.push_back(std::move(texts));
    }
  }
  if (!added.empty()) {
    const auto expected_size =
      referred_size + std::min(copied_size * vectors, texts_size);
    if (!EnterBlock(chunk) || held_size + added_size > 2 * expected_size) {
      return false;
    }
    may_refer = GlobalObjectCache::Get().TryHold(added_size, *session);
    if (!may_refer) {
      return false;
    }
    held_size += added_size;
    dictionaries.insert(std::make_move_iterator(added.begin()),
                        std::make_move_iterator(added.end()));
  }
  referred_size += copied_size;
  return true;
}

void StringReferences::Combine(StringReferences& other) {
  if (!session) {
    session = other.session;
  }
  dictionaries.merge(other.dictionaries);
  held_size += std::exchange(other.held_size, 0);
  referred_size += other.referred_size;
  other.Clear();
}

void StringReferences::Clear() {
  dictionaries.clear();
  if (held_size != 0) {
    GlobalObjectCache::Get().Release(std::exchange(held_size, 0), *session);
  }
  referred_size = 0;
}

}  // namespace duckdb
