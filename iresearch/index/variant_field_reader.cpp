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

#include "iresearch/index/variant_field_reader.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {
namespace {

constexpr auto kTyped = duckdb::VariantStats::TYPED_VALUE_INDEX;
constexpr auto kLeftover = duckdb::VariantStats::UNTYPED_VALUE_INDEX;
constexpr size_t kUnshredded = 1;
constexpr size_t kShredded = 2;

bool IsWrapped(const ColumnReader& node) {
  return node.Type().id() == duckdb::LogicalTypeId::STRUCT;
}

const ColumnReader& TypedValues(const ColumnReader& node) {
  return IsWrapped(node) ? node.StructField(kTyped) : node;
}

const ColumnReader* Leftovers(const ColumnReader& node) {
  if (!IsWrapped(node) || node.StructFieldCount() <= kLeftover) {
    return nullptr;
  }
  const auto& indexes = node.StructField(kLeftover);
  const auto& stats = indexes.MergedStatistics();
  const bool has_any =
    stats.CanHaveNoNull() &&
    (!duckdb::NumericStats::HasMax(stats) ||
     duckdb::NumericStats::GetMaxUnsafe<uint32_t>(stats) != 0);
  return has_any ? &indexes : nullptr;
}

bool HasLeftovers(const ColumnReader& node) {
  if (Leftovers(node)) {
    return true;
  }
  const auto& typed = TypedValues(node);
  if (const auto* elements = typed.Child()) {
    return HasLeftovers(*elements);
  }
  for (size_t i = 0; i < typed.StructFieldCount(); ++i) {
    if (HasLeftovers(typed.StructField(i))) {
      return true;
    }
  }
  return false;
}

}  // namespace

bool HasTypedFields(const ColumnReader& column) {
  bool has_typed = false;
  if (column.Type().id() == duckdb::LogicalTypeId::VARIANT) {
    column.VisitSubColumns([&](const ColumnReader::SubColumn& sub) {
      has_typed |= sub.index == kShredded;
    });
  }
  return has_typed;
}

VariantFieldReader::VariantFieldReader(
  const ColumnReader& column, ReadContext& ctx,
  std::span<const std::string_view> keys, duckdb::StorageIndex field,
  SharedPart part, const duckdb::LogicalType& type,
  duckdb::ClientContext& context, SharedColumns& shared)
  : _column{column},
    _ctx{ctx},
    _type{type},
    _context{context},
    _shared{shared},
    _field{std::move(field)},
    _part{part} {
  SDB_ASSERT(column.Type().id() == duckdb::LogicalTypeId::VARIANT);
  _path.reserve(keys.size());
  for (const auto key : keys) {
    _path.emplace_back(key);
  }
  if (column.InMemory() || column.Patched()) {
    return;
  }
  column.VisitSubColumns([&](const ColumnReader::SubColumn& sub) {
    if (sub.index == 0) {
      return;
    }
    if (sub.index == kUnshredded) {
      if (!_row_groups.empty()) {
        _row_groups.back().end = sub.first_row;
      }
      _row_groups.push_back({.begin = sub.first_row,
                             .end = column.RowCount(),
                             .unshredded = &sub.column});
    } else {
      _row_groups.back().shredded = &sub.column;
    }
  });
}

const VariantFieldReader::RowGroup& VariantFieldReader::RowGroupOf(
  uint64_t row) const {
  return *std::prev(absl::c_upper_bound(
    _row_groups, row,
    [](uint64_t row, const RowGroup& group) { return row < group.begin; }));
}

FieldBounds VariantFieldReader::BoundsAt(uint64_t row) const {
  if (_row_groups.empty() || _path.empty()) {
    return {.window = {.end = _column.RowCount()}};
  }
  const auto& group = RowGroupOf(row);
  FieldBounds bounds{.window = {.begin = group.begin, .end = group.end}};
  if (group.shredded) {
    auto stats = duckdb::VariantStats::CreateEmpty(_column.Type());
    stats.CopyValidity(_column.MergedStatistics());
    duckdb::VariantStats::SetShreddedStats(stats,
                                           group.shredded->MergedStatistics());
    bounds.stats = stats.PushdownExtract(_field);
  }
  return bounds;
}

void VariantFieldReader::Read(const SelectedRows& rows, duckdb::Vector& out,
                              duckdb::idx_t at, bool entire) {
  if (_row_groups.empty()) {
    ReadWhole(rows, out, at, entire);
    return;
  }
  for (duckdb::idx_t i = 0; i < rows.count;) {
    const auto first = rows.Row(i);
    if (!_open || first < _open->begin || first >= _open->end) {
      Open(RowGroupOf(first));
    }
    auto count = rows.count - i;
    if (rows.Row(rows.count - 1) >= _open->end) {
      count = 1;
      while (rows.Row(i + count) < _open->end) {
        ++count;
      }
    }
    const bool is_all = entire && count == rows.count;
    if (count == rows.count && rows.anchor >= _open->begin) {
      ReadRowGroup(rows, out, at, is_all);
      return;
    }
    const auto anchor = std::max(rows.anchor, _open->begin);
    auto& piece = column_internal::Allocated(_piece);
    for (duckdb::idx_t k = 0; k < count; ++k) {
      piece.set_index(k, rows.Row(i + k) - anchor);
    }
    ReadRowGroup({.anchor = anchor,
                  .sel = piece,
                  .count = count,
                  .span = rows.Row(i + count - 1) - anchor + 1},
                 out, at + i, is_all);
    i += count;
  }
}

void VariantFieldReader::Rewind() {
  if (_values) {
    _values->Rewind();
  }
}

void VariantFieldReader::Open(const RowGroup& group) {
  if (_open) {
    _shared.Drop(*_open->unshredded);
  }
  if (_values && _part == SharedPart::Whole) {
    _shared.Drop(_values->Column());
  }
  _open = &group;
  _values.reset();
  if (!group.shredded) {
    return;
  }
  const auto* node = group.shredded;
  _typed_keys = 0;
  while (_typed_keys < _path.size()) {
    const auto& typed = TypedValues(*node);
    if (!IsWrapped(typed)) {
      break;
    }
    const auto field = duckdb::VariantUtils::FindTypedField(
      typed.Type(), _path[_typed_keys].key);
    if (!field.IsValid()) {
      break;
    }
    node = &typed.StructField(field.GetIndex());
    ++_typed_keys;
  }
  if (_typed_keys < _path.size()) {
    node = Leftovers(*node);
    _has_leftovers = true;
  } else {
    const auto& typed = TypedValues(*node);
    _has_leftovers = HasLeftovers(*node);
    if (!_has_leftovers && !typed.Type().IsNested()) {
      node = &typed;
    }
  }
  if (!node) {
    return;
  }
  _values.emplace(*node, _ctx, _shared, _part);
  const auto shredded =
    _typed_keys == _path.size()
      ? node->Type()
      : duckdb::LogicalType::STRUCT(
          {{"typed_value", duckdb::LogicalType::BOOLEAN},
           {"untyped_value_index", duckdb::LogicalType::UINTEGER}});
  _parts =
    std::make_unique<ColumnReader::VectorScratch>(duckdb::LogicalType::STRUCT(
      {{"unshredded", group.unshredded->Type()}, {"shredded", shredded}}));
}

void VariantFieldReader::ReadRowGroup(const SelectedRows& rows,
                                      duckdb::Vector& out, duckdb::idx_t at,
                                      bool entire) {
  if (!_open->shredded) {
    ReadWhole(rows, out, at, entire);
    return;
  }
  if (!_values) {
    duckdb::FlatVector::SetNulls(out, at, at + rows.count);
    return;
  }
  const SelectedRows local{.anchor = rows.anchor - _open->begin,
                           .sel = rows.sel,
                           .count = rows.count,
                           .span = rows.span};
  const bool is_typed = _typed_keys == _path.size();
  if (is_typed && !_has_leftovers && _values->Column().Type() == _type) {
    _values->Read(local, out, at, entire);
    return;
  }
  auto& parts = _parts->Reset();
  auto& entries = duckdb::StructVector::GetEntries(parts);
  if (_has_leftovers) {
    const auto& unshredded = *_open->unshredded;
    entries[0].Reference(
      _shared.Read(unshredded, unshredded, unshredded.Type(), _ctx, local));
  } else {
    duckdb::ConstantVector::SetNull(entries[0], duckdb::count_t{rows.count});
  }
  if (is_typed) {
    _values->Read(local, entries[1], 0, /*entire=*/true);
  } else {
    auto& wrapped = duckdb::StructVector::GetEntries(entries[1]);
    duckdb::ConstantVector::SetNull(wrapped[kTyped],
                                    duckdb::count_t{rows.count});
    _values->Read(local, wrapped[kLeftover], 0, /*entire=*/true);
  }
  duckdb::FlatVector::SetSize(parts, rows.count);
  duckdb::Vector variants{duckdb::LogicalType::VARIANT(), nullptr};
  variants.Shred(parts, rows.count);
  if (is_typed) {
    Put(variants, rows.count, out, at, entire);
  } else {
    ExtractRest(variants, _typed_keys, rows.count, out, at, entire);
  }
}

void VariantFieldReader::ReadWhole(const SelectedRows& rows,
                                   duckdb::Vector& out, duckdb::idx_t at,
                                   bool entire) {
  const auto& row_group = _open ? *_open->unshredded : _column;
  ExtractRest(_shared.Read(row_group, _column, _column.Type(), _ctx, rows), 0,
              rows.count, out, at, entire);
}

void VariantFieldReader::ExtractRest(const duckdb::Vector& variants,
                                     size_t keys, duckdb::idx_t count,
                                     duckdb::Vector& out, duckdb::idx_t at,
                                     bool entire) {
  const bool is_result =
    entire && at == 0 && _type.id() == duckdb::LogicalTypeId::VARIANT;
  auto& extracted =
    is_result ? out : ResetScratch(_extracted, duckdb::LogicalType::VARIANT());
  duckdb::VariantUtils::VariantExtract(variants, std::span{_path}.subspan(keys),
                                       extracted, count);
  if (!is_result) {
    Put(extracted, count, out, at, entire);
  }
}

void VariantFieldReader::Put(duckdb::Vector& variants, duckdb::idx_t count,
                             duckdb::Vector& out, duckdb::idx_t at,
                             bool entire) {
  const bool in_place = entire && at == 0;
  if (_type.id() == duckdb::LogicalTypeId::VARIANT) {
    if (in_place) {
      out.Reference(variants);
    } else {
      duckdb::VectorOperations::Copy(variants, out, count, 0, at);
    }
    return;
  }
  if (in_place) {
    duckdb::VectorOperations::Cast(_context, variants, out, count);
    return;
  }
  auto& casted = ResetScratch(_casted, _type);
  duckdb::VectorOperations::Cast(_context, variants, casted, count);
  duckdb::VectorOperations::Copy(casted, out, count, 0, at);
}

}  // namespace irs
