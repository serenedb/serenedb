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

#include "server/execution/sort/row_format.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/base/optimization.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <string_view>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/collection/tuple_data_allocator.hpp"

namespace irs {
namespace {

using duckdb::data_ptr_t;
using duckdb::FlatVector;
using duckdb::TupleDataAllocator;

std::shared_ptr<duckdb::TupleDataLayout> LayoutOf(const KeyedRows& rows) {
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
  layout->Initialize(
    rows.Types(), rows.CanHaveNull()
                    ? duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES
                    : duckdb::TupleDataValidityType::CANNOT_HAVE_NULL_VALUES);
  return layout;
}

size_t KeysWidthOf(const KeyedRows& rows,
                   const duckdb::TupleDataLayout& layout) {
  size_t columns = 0;
  for (const KeyedRows::Key& key : rows.Keys()) {
    columns = std::max(columns, key.column + 1);
  }
  return columns == rows.Types().size() ? layout.GetRowWidth()
                                        : layout.GetOffsets()[columns];
}

struct OverlapAxis : Axis<0u, 1u, 2u, 4u, 8u, 16u, 32u, 64u> {
  static constexpr uint32_t Of(size_t width) noexcept {
    return width > 2 * kKeys.back()
             ? 0
             : static_cast<uint32_t>(std::bit_ceil(width) / 2);
  }
};

void CopyFixed(std::span<const ordering::WordRow> rows, data_ptr_t to,
               size_t width) {
  const auto copy_each = [&](auto copy) {
    for (const auto& row : rows) {
      copy(to, RowAt(row.row));
      to += width;
    }
  };
  Resolve<OverlapAxis>(width, [&]<uint32_t Half> {
    if constexpr (Half == 0) {
      copy_each(
        [&](data_ptr_t to, data_ptr_t from) { std::memcpy(to, from, width); });
    } else if (width == 2 * Half) {
      copy_each([](data_ptr_t to, data_ptr_t from) {
        std::memcpy(to, from, 2 * Half);
      });
    } else {
      copy_each([&](data_ptr_t to, data_ptr_t from) {
        std::memcpy(to, from, Half);
        std::memcpy(to + width - Half, from + width - Half, Half);
      });
    }
  });
}

}  // namespace

RowFormat::RowFormat(duckdb::ClientContext& context, const KeyedRows& rows)
  : _allocator{context.memory->sort_allocator},
    _columns{rows},
    _rows{context, LayoutOf(rows), duckdb::MemoryTag::ORDER_BY},
    _width{_rows.GetLayout().GetRowWidth()},
    _keys_width{KeysWidthOf(rows, _rows.GetLayout())},
    _key_array_bytes{
      absl::c_accumulate(rows.KeyTypes(), size_t{0},
                         [](size_t bytes, const duckdb::LogicalType& type) {
                           return bytes + KeyColumns::ColumnBytes(type);
                         })} {}

std::string RowFormat::SortKeyOf(uint64_t row) const {
  return _columns.SortKey(
    [&](size_t column, size_t words,
        duckdb::string_t& text) -> duckdb::const_data_ptr_t {
      if (_columns.CanHaveNull() && !RowWords::IsValid(row, column)) {
        return nullptr;
      }
      const auto* const value = RowAt(row) + Layout().GetOffsets()[column];
      if (words == 0) {
        return value;
      }
      text = {reinterpret_cast<const char*>(value),
              value[words * sizeof(uint64_t) - 1]};
      return duckdb::const_data_ptr_cast(&text);
    });
}

KeyBounds RowFormat::BoundsOf(data_ptr_t row, data_ptr_t heap,
                              size_t most_text) const {
  constexpr std::string_view kBehindAll = "\xFE\xFE\xFE\xFE\xFE\xFE\xFE\xFE";
  constexpr size_t kLeastText = SharedText::kMost + kBehindAll.size();
  struct Text {
    size_t offset;
    std::string_view bytes;
    std::string_view least_tail;
    std::string_view most_tail;
  };
  absl::InlinedVector<Text, 4> texts;
  bool is_cut = false;
  for (size_t i = 0; i < _columns.Keys().size(); ++i) {
    const size_t column = _columns.Keys()[i].column;
    if (_columns.KeyTypes()[i].InternalType() !=
          duckdb::PhysicalType::VARCHAR ||
        (_columns.CanHaveNull() &&
         !RowWords::IsValid(reinterpret_cast<uintptr_t>(row), column))) {
      continue;
    }
    const size_t offset = Layout().GetOffsets()[column];
    const auto stored = duckdb::Load<duckdb::string_t>(row + offset);
    const bool is_repeated = absl::c_any_of(
      texts, [&](const Text& text) { return text.offset == offset; });
    if (stored.IsInlined() || is_repeated) {
      continue;
    }
    Text text{
      .offset = offset,
      .bytes = {duckdb::const_char_ptr_cast(heap) +
                  reinterpret_cast<uintptr_t>(stored.GetPointer()),
                stored.GetSize()},
    };
    const size_t kept = std::max(most_text, kLeastText);
    if (text.bytes.size() > kept + kBehindAll.size() &&
        text.bytes.substr(kept, kBehindAll.size()) < kBehindAll) {
      const bool falls =
        _columns.KeyModifiers()[i].order_type == duckdb::OrderType::DESCENDING;
      text.bytes = text.bytes.substr(0, kept);
      (falls ? text.least_tail : text.most_tail) = kBehindAll;
      is_cut = true;
    }
    texts.push_back(text);
  }
  const auto bytes_with = [&](std::string_view Text::* tail) {
    return absl::c_accumulate(
      texts, _keys_width, [&](size_t bytes, const Text& text) {
        return bytes + text.bytes.size() + (text.*tail).size();
      });
  };
  const auto copy_with = [&](std::string_view Text::* tail, data_ptr_t to) {
    std::memcpy(to, row, _keys_width);
    data_ptr_t end = to + _keys_width;
    for (const Text& text : texts) {
      const auto* const begin = duckdb::const_char_ptr_cast(end);
      end = absl::c_copy(text.bytes, end);
      end = absl::c_copy(text.*tail, end);
      const auto size = text.bytes.size() + (text.*tail).size();
      duckdb::Store(duckdb::string_t{begin, static_cast<uint32_t>(size)},
                    to + text.offset);
    }
  };
  const size_t least = duckdb::AlignValue(bytes_with(&Text::least_tail));
  auto bounds =
    _allocator.Allocate(is_cut ? least + bytes_with(&Text::most_tail) : least);
  copy_with(&Text::least_tail, bounds.get());
  if (is_cut) {
    copy_with(&Text::most_tail, bounds.get() + least);
  }
  return {std::move(bounds), is_cut ? least : 0};
}

RowFormat::Parts RowFormat::PartsFor(std::span<const KeyRange> ranges) const {
  const auto keys = _columns.Keys().first(ranges.size());
  Parts parts;
  parts.reserve(3 * keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto type = _columns.KeyTypes()[i].InternalType();
    const auto& modifiers = _columns.KeyModifiers()[i];
    const KeyRange& range = ranges[i];
    const auto source_of = [&](uint32_t part) {
      return RowWords::Source{
        .offset = static_cast<uint32_t>(Layout().GetOffsets()[keys[i].column]),
        .column = static_cast<uint32_t>(keys[i].column),
        .key = static_cast<uint32_t>(i),
        .part = part,
        .type = type,
        .is_text_word = keys[i].is_text_word,
        .has_null = range.has_null,
        .nulls_first = NullsFirst(modifiers),
        .flip = FlipOf(modifiers, type),
        .null_word = part == kNullRank ? 0 : range.words[part].least,
      };
    };
    VisitKeyParts(type, modifiers, range, source_of,
                  [&](const auto& part) { parts.push_back(part); });
  }
  return parts;
}

std::vector<ordering::KeyBits::Field> RowFormat::StartFields(
  std::span<const KeyRange> ranges) const {
  const auto same = [](uint64_t value) {
    return ordering::KeyBits::Field{.least = value};
  };
  std::vector<ordering::KeyBits::Field> fields;
  fields.reserve(ranges.size() * RowWords::kParts);
  for (size_t key = 0; key < ranges.size(); ++key) {
    const KeyRange& range = ranges[key];
    const bool nulls_first = NullsFirst(_columns.KeyModifiers()[key]);
    const bool all_null = range.has_null && range.words[0].Empty();
    fields.push_back(same(range.words[0].least));
    fields.push_back(same(range.words[1].least));
    fields.push_back(same(uint64_t{nulls_first != all_null}));
  }
  PlanFor(ranges).VisitStart(
    [&](const RowWords::Source& source, const ordering::KeyBits::Field& field) {
      fields[RowWords::PartOf(source.key, source.part)] = field;
    });
  return fields;
}

void RowFormat::StoreTextWords(const duckdb::DataChunk& rows, size_t begin,
                               size_t count, const data_ptr_t* to) const {
  for (const KeyedRows::Key& key : _columns.Keys()) {
    if (!key.is_text_word) {
      continue;
    }
    const duckdb::Vector& column = rows.data[key.column];
    const auto* const words = FlatVector::GetData<uint64_t>(column) + begin;
    const size_t offset = Layout().GetOffsets()[key.column];
    for (size_t i = 0; i < count; ++i) {
      absl::big_endian::Store64(to[i] + offset, words[i]);
    }
    const auto& validity = FlatVector::Validity(column);
    if (validity.CannotHaveNull()) {
      continue;
    }
    for (size_t i = 0; i < count; ++i) {
      if (!validity.RowIsValid(begin + i)) {
        RowWords::SetInvalid(to[i], key.column);
      }
    }
  }
}

RowGatherer::RowGatherer(const RowFormat& format,
                         std::vector<duckdb::column_t> columns, HeldChunks held)
  : _format{format} {
  const size_t gathered = columns.size();
  for (size_t i = 0; i < gathered; ++i) {
    if (const auto order = format.Columns().EncodedOrder(columns[i])) {
      Decoded decoded{.at = static_cast<uint32_t>(i), .order = *order};
      if (const auto exact = format.Columns().ExactColumn(columns[i])) {
        decoded.exact = static_cast<uint32_t>(columns.size());
        columns.push_back(*exact);
      }
      _decoded.push_back(decoded);
    }
  }
  duckdb::TupleDataCollection::InitializeChunkState(
    _state, format.Columns().Types(), std::move(columns));
  if (held == HeldChunks::Several) {
    for (size_t i = 0; i < _state.column_ids.size(); ++i) {
      const auto& type = format.Columns().Types()[_state.column_ids[i]];
      if (type.id() != duckdb::LogicalTypeId::ARRAY) {
        _state.cached_cast_vectors[i].reset();
        _state.cached_cast_vector_cache[i].reset();
      }
    }
  }
  for (uint32_t i = 0; i < gathered; ++i) {
    const auto column = _state.column_ids[i];
    if (format.Columns().EncodedOrder(column)) {
      continue;
    }
    const auto type = format.Columns().Types()[column].InternalType();
    const bool is_sliced =
      duckdb::TypeIsConstantSize(type) || type == duckdb::PhysicalType::VARCHAR;
    (is_sliced ? _sliced : _nested).push_back(i);
  }
  if (const size_t width = format.Width();
      width > ABSL_CACHELINE_SIZE || !format.Layout().AllConstant()) {
    _row_lines = math::DivCeil64(width, ABSL_CACHELINE_SIZE) + 1;
  }
}

data_ptr_t* RowGatherer::Rows() {
  return FlatVector::GetDataMutable<data_ptr_t>(_state.row_locations);
}

void RowGatherer::Gather(size_t count, duckdb::DataChunk& to,
                         std::span<const data_ptr_t> next) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  duckdb::TupleDataCollection::ResetCachedCastVectors(_state,
                                                      _state.column_ids);
  const std::span<const data_ptr_t> rows{Rows(), count};
  const size_t together =
    _row_lines == 0 ? _format.RowsTogether() : RowsAhead();
  if (const size_t first = std::min(count, together); _fetched < first) {
    PrefetchRows(rows.first(first).subspan(_fetched), 0, _row_lines);
  }
  for (size_t begin = 0; begin < count; begin += together) {
    const size_t end = std::min(begin + together, count);
    GatherSlice(
      begin, end - begin,
      end == count ? next : rows.subspan(end, std::min(count - end, together)),
      to);
  }
  _fetched = next.size();
  for (const uint32_t i : _nested) {
    GatherColumn(i, all, count, to.data[i]);
  }
  for (const Decoded& column : _decoded) {
    DecodeColumn(column, count, to.data[column.at]);
  }
  to.SetChildCardinality(count);
}

void RowGatherer::PrefetchRows(std::span<const data_ptr_t> rows, size_t begin,
                               size_t end) const {
  const size_t last = _format.Width() - 1;
  for (size_t line = begin; line < end; ++line) {
    const size_t at = std::min(line * ABSL_CACHELINE_SIZE, last);
    for (const data_ptr_t row : rows) {
      __builtin_prefetch(row + at);
    }
  }
}

void RowGatherer::GatherSlice(size_t begin, size_t count,
                              std::span<const data_ptr_t> next,
                              duckdb::DataChunk& to) {
  const auto slice = _slices.Slice(begin, count);
  for (size_t at = 0; at < _sliced.size(); ++at) {
    PrefetchRows(next, _row_lines * at / _sliced.size(),
                 _row_lines * (at + 1) / _sliced.size());
    const uint32_t i = _sliced[at];
    const auto column = _state.column_ids[i];
    if (const size_t words = _format.Columns().TextWords(column); words != 0) {
      GatherTexts(begin, count, column, words, to.data[i]);
    } else {
      GatherColumn(i, slice, count, to.data[i]);
    }
  }
}

void RowGatherer::GatherColumn(size_t at, const duckdb::SelectionVector& rows,
                               size_t count, duckdb::Vector& to) {
  _format.Rows().Gather(_state.row_locations, rows, count,
                        _state.column_ids[at], to, rows,
                        _state.cached_cast_vectors[at].get());
}

void RowGatherer::DecodeColumn(const Decoded& column, size_t count,
                               duckdb::Vector& to) {
  GatherColumn(column.at, *FlatVector::IncrementalSelectionVector(), count,
               _encoded);
  duckdb::CreateSortKeyHelpers::DecodeSortKeys(
    {FlatVector::GetData<duckdb::string_t>(_encoded), count}, to,
    _format.Columns().OrderModifiers()[column.order]);
  if (column.exact) {
    CopyExact(*column.exact, count, to);
  }
}

void RowGatherer::CopyExact(uint32_t at, size_t count, duckdb::Vector& to) {
  const auto column = _state.column_ids[at];
  const std::span rows{Rows(), count};
  const auto has_exact = [&](data_ptr_t row) {
    return RowWords::IsValid(reinterpret_cast<uintptr_t>(row), column);
  };
  auto begin = absl::c_find_if(rows, has_exact);
  if (begin == rows.end()) {
    return;
  }
  duckdb::Vector lists{_format.Columns().Types()[column]};
  GatherColumn(at, *FlatVector::IncrementalSelectionVector(), count, lists);
  const auto& values = duckdb::ListVector::GetChild(lists);
  size_t copied = 0;
  while (begin != rows.end()) {
    const auto end = std::find_if_not(begin, rows.end(), has_exact);
    const auto run = static_cast<size_t>(end - begin);
    duckdb::VectorOperations::Copy(values, to, copied + run, copied,
                                   static_cast<size_t>(begin - rows.begin()));
    copied += run;
    begin = std::find_if(end, rows.end(), has_exact);
  }
}

void RowGatherer::GatherTexts(size_t begin, size_t count, size_t column,
                              size_t words, duckdb::Vector& to) {
  const data_ptr_t* const rows = Rows();
  const size_t offset = _format.Layout().GetOffsets()[column];
  const size_t size = offset + words * sizeof(uint64_t) - 1;
  auto* const texts = FlatVector::GetDataMutable<duckdb::string_t>(to);
  for (size_t i = begin; i < begin + count; ++i) {
    texts[i] = {reinterpret_cast<const char*>(rows[i] + offset), rows[i][size]};
  }
  if (!_format.Columns().CanHaveNull()) {
    return;
  }
  auto& validity = FlatVector::ValidityMutable(to);
  for (size_t i = begin; i < begin + count; ++i) {
    if (!RowWords::IsValid(reinterpret_cast<uintptr_t>(rows[i]), column)) {
      validity.SetInvalid(i);
    }
  }
}

RowCopier::RowCopier(const RowFormat& format) : _format{format} {
  duckdb::TupleDataCollection::InitializeChunkState(_state,
                                                    format.Columns().Types());
}

size_t RowCopier::Copy(std::span<const ordering::WordRow> rows, data_ptr_t to,
                       data_ptr_t heap, uint64_t heap_address) {
  SDB_ASSERT(rows.size() <= STANDARD_VECTOR_SIZE);
  const size_t width = _format.Width();
  CopyFixed(rows, to, width);
  if (!heap || _format.Layout().AllConstant()) {
    return 0;
  }
  const data_ptr_t first_heap = heap;
  auto* const locations =
    FlatVector::GetDataMutable<data_ptr_t>(_state.row_locations);
  for (size_t i = 0; i < rows.size(); ++i) {
    locations[i] = RowAt(rows[i].row);
  }
  _format.Rows().FindHeapPointers(_state, rows.size());
  const auto* const sizes =
    FlatVector::GetData<duckdb::idx_t>(_state.heap_sizes);
  const auto* const from =
    FlatVector::GetData<data_ptr_t>(_state.heap_locations);
  auto* const moved = FlatVector::GetDataMutable<data_ptr_t>(_moved);
  for (size_t i = 0; i < rows.size(); ++i) {
    moved[i] = RowAt(heap_address);
    if (sizes[i] != 0) {
      duckdb::CopyBytesWithSlack(heap, reinterpret_cast<const char*>(from[i]),
                                 sizes[i]);
      heap += sizes[i];
      heap_address += sizes[i];
    }
    locations[i] = to + i * width;
  }
  TupleDataAllocator::RecomputeHeapPointers(
    _state.heap_locations, *FlatVector::IncrementalSelectionVector(), locations,
    _moved, 0, rows.size(), _format.Layout(), 0);
  return static_cast<size_t>(heap - first_heap);
}

void PointHeaps(const RowFormat& format, data_ptr_t rows, size_t count,
                data_ptr_t from, data_ptr_t to) {
  if (format.Layout().AllConstant()) {
    return;
  }
  const auto pointer = [](data_ptr_t value) {
    return duckdb::Vector{
      duckdb::Value::POINTER(reinterpret_cast<uintptr_t>(value)),
      duckdb::count_t{STANDARD_VECTOR_SIZE}};
  };
  auto written = pointer(from);
  auto read = pointer(to);
  std::array<data_ptr_t, STANDARD_VECTOR_SIZE> locations;
  for (size_t begin = 0; begin < count; begin += locations.size()) {
    const size_t size = std::min(count - begin, locations.size());
    for (size_t i = 0; i < size; ++i) {
      locations[i] = rows + (begin + i) * format.Width();
    }
    TupleDataAllocator::RecomputeHeapPointers(
      written, *duckdb::ConstantVector::ZeroSelectionVector(), locations.data(),
      read, 0, size, format.Layout(), 0);
  }
  VerifyRows(format, rows, count);
}

void VerifyRows(const RowFormat& format, data_ptr_t rows, size_t count) {
#ifdef DEBUG
  if (format.Layout().AllConstant()) {
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    const data_ptr_t row = rows + i * format.Width();
    TupleDataAllocator::VerifyStrings(format.Layout(), &row, 0, 1, 0);
  }
#endif
}

}  // namespace irs
