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

#include "iresearch/common/sorting/row_sort.hpp"

#include <array>
#include <functional>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/sorting/sort_key_range.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {
namespace {

LogicalType RowSortKeyLogicalType(idx_t key_width) {
  return key_width <= sizeof(int64_t) ? LogicalType::BIGINT : LogicalType::BLOB;
}

SortKeyType RowSortKeyType(idx_t key_width) {
  return TupleDataLayout::GetSortKeyType(
    key_width, RowSortKeyLogicalType(key_width), true);
}

template<typename OP>
auto RowSortDispatch(SortKeyType sort_key_type, OP&& op) {
  switch (sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE) \
  case SortKeyType::SORT_KEY_TYPE:          \
    return op.template operator()<SortKeyType::SORT_KEY_TYPE>();
    DUCKDB_FOR_EACH_PAYLOAD_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
    default:
      throw InternalException("RowSort for %s",
                              magic_enum::enum_name(sort_key_type));
  }
}

idx_t RowSortKeySize(SortKeyType sort_key_type) {
  return RowSortDispatch(sort_key_type, []<SortKeyType TYPE>() -> idx_t {
    return sizeof(SortKey<TYPE>);
  });
}

template<SortKeyType SORT_KEY_TYPE>
void RowSortAppend(DataChunk& chunk,
                   const std::vector<OrderModifiers>& modifiers, idx_t first,
                   data_ptr_t keys, ArenaAllocator& heap, data_ptr_t* targets,
                   std::vector<idx_t>& offsets, DataChunk& blobs) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  const auto rows = chunk.size();
  const auto sort_keys = reinterpret_cast<SORT_KEY*>(keys) + first;
  const auto finish = [&](auto&& construct) {
    for (idx_t i = 0; i < rows; i++) {
      construct(sort_keys[i], i);
      sort_keys[i].payload.u.pad = first + i;
    }
  };
  if constexpr (SORT_KEY::CONSTANT_SIZE) {
    for (idx_t i = 0; i < rows; i++) {
      sort_keys[i] = SORT_KEY();
      targets[i] = data_ptr_cast(&sort_keys[i].part0);
    }
    CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, targets, offsets);
    finish([&](SORT_KEY& key, idx_t i) {
      D_ASSERT(offsets[i] <= SORT_KEY::INLINE_LENGTH);
      key.ByteSwap();
    });
  } else {
    blobs.Reset();
    CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, blobs.data[0]);
    const auto values = FlatVector::GetData<string_t>(blobs.data[0]);
    finish([&](SORT_KEY& key, idx_t i) {
      const auto size = values[i].GetSize();
      data_ptr_t heap_ptr =
        size > SORT_KEY::INLINE_LENGTH ? heap.Allocate(size) : nullptr;
      key.Construct(values[i], heap_ptr);
    });
  }
}

template<SortKeyType SORT_KEY_TYPE>
idx_t RowMergeRuns(const_data_ptr_t data, const std::vector<idx_t>& ends,
                   std::vector<idx_t>& next, LoserTree<>& tree,
                   std::span<sel_t> order) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  const auto keys = reinterpret_cast<const SORT_KEY*>(data);
  const auto runs = ends.size();
  if (runs == 0) {
    return 0;
  }
  const auto before = [&](idx_t a, idx_t b) {
    const auto a_done = next[a] == ends[a];
    if (a_done || next[b] == ends[b]) {
      return !a_done;
    }
    const auto& a_key = keys[next[a]];
    const auto& b_key = keys[next[b]];
    if (a_key < b_key) {
      return true;
    }
    return !(b_key < a_key) && a < b;
  };
  if (next.empty()) {
    next.resize(runs);
    for (idx_t run = 1; run < runs; run++) {
      next[run] = ends[run - 1];
    }
    tree.Build(runs, std::identity{}, before);
  }
  idx_t written = 0;
  while (written < order.size() && next[tree.winner] != ends[tree.winner]) {
    order[written++] =
      UnsafeNumericCast<sel_t>(keys[next[tree.winner]++].payload.u.pad);
    tree.Replay(tree.winner, before);
  }
  return written;
}

}  // namespace

idx_t RowSort::Bytes(idx_t key_width, idx_t rows, idx_t key_bytes) {
  const auto sort_key_type = RowSortKeyType(key_width);
  auto bytes = rows * RowSortKeySize(sort_key_type);
  if (key_width == DConstants::INVALID_INDEX) {
    bytes += 2 * key_bytes;
  } else if (!SortKeyUtils::IsConstantSize(sort_key_type)) {
    bytes += rows * key_width;
  }
  return bytes;
}

RowSort::RowSort(const std::vector<LogicalType>& types,
                 std::vector<OrderModifiers> modifiers_p, idx_t capacity_p)
  : modifiers(std::move(modifiers_p)),
    sort_width(TupleDataLayout::GetSortKeyWidth(types)),
    sort_key_type(RowSortKeyType(sort_width)),
    capacity(capacity_p),
    count(0),
    keys(Allocator::DefaultAllocator().Allocate(capacity *
                                                RowSortKeySize(sort_key_type))),
    heap(Allocator::DefaultAllocator()) {
  D_ASSERT(!types.empty() && types.size() == modifiers.size());
  D_ASSERT(SortKeyUtils::IsConstantSize(sort_key_type) ||
           RowSortKeyLogicalType(sort_width).id() == LogicalTypeId::BLOB);
  if (SortKeyUtils::IsConstantSize(sort_key_type)) {
    targets =
      std::make_unique_for_overwrite<data_ptr_t[]>(STANDARD_VECTOR_SIZE);
    offsets.reserve(STANDARD_VECTOR_SIZE);
  } else {
    const std::array<LogicalType, 1> blob_types{LogicalType::BLOB};
    blobs.Initialize(Allocator::DefaultAllocator(), blob_types);
  }
}

void RowSort::Append(DataChunk& chunk) {
  D_ASSERT(chunk.size() <= STANDARD_VECTOR_SIZE &&
           count + chunk.size() <= capacity);
  RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
    RowSortAppend<TYPE>(chunk, modifiers, count, keys.get(), heap,
                        targets.get(), offsets, blobs);
  });
  count += chunk.size();
}

void RowSort::Sort(std::span<sel_t> order) {
  D_ASSERT(order.size() == count && run_ends.empty());
  SortRun();
  RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
    const auto sorted = reinterpret_cast<const SortKey<TYPE>*>(keys.get());
    for (idx_t i = 0; i < count; i++) {
      order[i] = UnsafeNumericCast<sel_t>(sorted[i].payload.u.pad);
    }
  });
}

void RowSort::SortRun() {
  D_ASSERT(run_next.empty());
  const auto begin = run_ends.empty() ? 0 : run_ends.back();
  if (begin == count) {
    return;
  }
  RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
    const auto first = reinterpret_cast<SortKey<TYPE>*>(keys.get());
    SortKeyRange<SortKey<TYPE>>(first + begin, first + count, sort_width, false,
                                {}, nullptr);
  });
  run_ends.push_back(count);
}

idx_t RowSort::MergeRuns(std::span<sel_t> order) {
  D_ASSERT(run_ends.empty() ? count == 0 : run_ends.back() == count);
  return RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
    return RowMergeRuns<TYPE>(keys.get(), run_ends, run_next, tree, order);
  });
}

}  // namespace duckdb
