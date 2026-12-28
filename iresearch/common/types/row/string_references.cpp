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

#include <algorithm>
#include <iterator>
#include <limits>
#include <utility>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static constexpr idx_t kMaxHeldPerReferred = 2;

static bool KeepsRows(const PhysicalOperator& sink) {
  switch (sink.type) {
    case PhysicalOperatorType::HASH_GROUP_BY:
    case PhysicalOperatorType::HASH_JOIN:
    case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
    case PhysicalOperatorType::IE_JOIN:
    case PhysicalOperatorType::ASOF_JOIN:
    case PhysicalOperatorType::ORDER_BY:
    case PhysicalOperatorType::WINDOW:
    case PhysicalOperatorType::COPY_TO_FILE:
    case PhysicalOperatorType::BATCH_COPY_TO_FILE:
      return true;
    case PhysicalOperatorType::UNGROUPED_AGGREGATE:
      return bool(downCast<PhysicalUngroupedAggregate>(sink).distinct_data);
    default:
      return false;
  }
}

static double RowsOfSource(Pipeline& pipeline) {
  static constexpr auto kUnknown = std::numeric_limits<double>::infinity();
  const auto source = pipeline.GetSource();
  if (!source) {
    return kUnknown;
  }
  if (source->type != PhysicalOperatorType::TABLE_SCAN) {
    return source->estimated_cardinality == 0
             ? kUnknown
             : double(source->estimated_cardinality);
  }
  const auto& scan = downCast<PhysicalTableScan>(*source);
  const auto cardinality = scan.function.cardinality;
  const auto statistics =
    cardinality ? cardinality(pipeline.GetClientContext(), scan.bind_data.get())
                : nullptr;
  return statistics && statistics->has_max_cardinality
           ? double(statistics->max_cardinality)
           : kUnknown;
}

void StringReferenceLimits::Find(Pipeline& pipeline) {
  reference_set_t<const PhysicalOperator> competitors;
  for (const auto& other : pipeline.executor.GetPipelines()) {
    const auto sink = other->GetSink();
    if (sink && KeepsRows(*sink)) {
      competitors.insert(*sink);
    }
    if (sink == pipeline.GetSink()) {
      input_rows += RowsOfSource(*other);
    }
  }
  if (input_rows == 0) {
    input_rows = RowsOfSource(pipeline);
  }
  memory =
    memory_state.GetFairShare(pipeline.GetClientContext(), competitors.size());
}

bool StringReferenceLimits::AllRowsFit(Pipeline& pipeline,
                                       const TextsSample& sample,
                                       const idx_t row_width) {
  std::call_once(once, [&] { Find(pipeline); });
  const auto size = sample.added_rows * (row_width + lookup_size_per_row) +
                    std::clamp(sample.dictionaries_size, sample.texts_size,
                               kMaxHeldPerReferred * sample.texts_size);
  return input_rows / double(sample.scanned_rows) * double(size) <=
         double(memory);
}

static optional_ptr<const DictionaryEntry> DictionaryOf(const Vector& vector) {
  if (vector.GetType().InternalType() != PhysicalType::VARCHAR ||
      vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return nullptr;
  }
  return downCast<DictionaryBuffer>(vector.Buffer()).GetEntry();
}

static std::shared_ptr<const CachedTexts> TextsOf(const Vector& vector) {
  const auto dictionary = DictionaryOf(vector);
  return dictionary ? dictionary->cached_texts.lock() : nullptr;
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
  if (absl::c_any_of(chunk.data, [&](const Vector& vector) {
        const auto dictionary = DictionaryOf(vector);
        return dictionary && !dictionary->cached_texts.expired() &&
               dictionary->cached_texts.owner_equal(current_block);
      })) {
    return may_refer;
  }
  std::shared_ptr<const CachedTexts> first;
  TextsSample block;
  for (const auto& vector : chunk.data) {
    if (const auto texts = TextsOf(vector)) {
      first = first ? first : texts;
      block.texts_size += texts->row_count * texts->mean_length;
      block.dictionaries_size += texts->cached_size;
    }
  }
  if (!first) {
    return false;
  }
  current_block = first;
  block.scanned_rows = first->row_count;
  block.added_rows = first->row_count;
  may_refer = limits->AllRowsFit(
    *pipeline, seen.scanned_rows == 0 ? block : seen, row_width);
  seen.scanned_rows += block.scanned_rows;
  seen.dictionaries_size += block.dictionaries_size;
  return may_refer;
}

bool StringReferences::TryRefer(const DataChunk& chunk,
                                const std::vector<column_t>& columns,
                                const idx_t rows, const idx_t copied_size) {
  seen.added_rows += rows;
  seen.texts_size += copied_size;
  if (copied_size == 0) {
    return false;
  }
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
    if (!EnterBlock(chunk) ||
        held_size + added_size > kMaxHeldPerReferred * expected_size) {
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
