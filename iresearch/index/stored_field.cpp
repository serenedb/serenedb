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

#include "iresearch/index/stored_field.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iterator>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

const irs::ColumnReader& LeafOf(const irs::ColumnReader& column,
                                const ExtractPath& path) {
  const auto* leaf = &column;
  for (const auto field : path.struct_fields) {
    SDB_ASSERT(leaf->Type().id() == duckdb::LogicalTypeId::STRUCT);
    leaf = &leaf->StructField(field);
  }
  return *leaf;
}

duckdb::StorageIndex IndexOf(const ExtractPath& path,
                             const duckdb::LogicalType& type) {
  std::vector<duckdb::StorageIndex> steps;
  const auto add = [&](const auto& step) {
    const bool is_last = steps.empty();
    duckdb::StorageIndex index{step, std::exchange(steps, {})};
    if (is_last) {
      index.SetType(type);
    }
    steps.push_back(std::move(index));
  };
  for (const auto key : path.variant_keys | std::views::reverse) {
    add(std::string{key});
  }
  for (const auto field : path.struct_fields | std::views::reverse) {
    add(duckdb::idx_t{field});
  }
  return steps.empty() ? duckdb::StorageIndex{} : std::move(steps.front());
}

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

bool ExtractPath::Holds(const ExtractPath& field) const noexcept {
  const auto is_prefix = [](const auto& prefix, const auto& steps) {
    return prefix.size() <= steps.size() &&
           absl::c_equal(prefix, std::span{steps}.first(prefix.size()));
  };
  return is_prefix(struct_fields, field.struct_fields) &&
         is_prefix(variant_keys, field.variant_keys);
}

const ColumnReader* DirectExtractLeaf(const ColumnReader& column,
                                      const ExtractPath& path,
                                      const duckdb::LogicalType& scan_type) {
  if (!path.variant_keys.empty()) {
    return nullptr;
  }
  const auto& leaf = LeafOf(column, path);
  return leaf.Type() == scan_type ? &leaf : nullptr;
}

std::unique_ptr<duckdb::BaseStatistics> FieldStatistics(
  const duckdb::BaseStatistics& column, const ExtractPath& path,
  const duckdb::LogicalType& type) {
  return column.PushdownExtract(IndexOf(path, type));
}

bool HasTypedFields(const ColumnReader& column) {
  bool has_typed = false;
  if (column.Type().id() == duckdb::LogicalTypeId::VARIANT) {
    column.VisitSubColumns([&](const ColumnReader::SubColumn& sub) {
      has_typed |= sub.index == kShredded;
    });
  }
  return has_typed;
}

StoredField::StoredField(const ColumnReader& column, const ExtractPath& path)
  : _leaf{&LeafOf(column, path)} {
  if (_leaf->Type().id() != duckdb::LogicalTypeId::VARIANT) {
    SDB_ASSERT(path.variant_keys.empty());
    return;
  }
  _keys.reserve(path.variant_keys.size());
  for (const auto key : path.variant_keys) {
    _keys.emplace_back(key);
  }
  if (_leaf->InMemory() || _leaf->Patched()) {
    return;
  }
  _leaf->VisitSubColumns([&](const ColumnReader::SubColumn& sub) {
    if (sub.index == kUnshredded) {
      if (!_row_groups.empty()) {
        _row_groups.back().end = sub.first_row;
      }
      _row_groups.push_back({.begin = sub.first_row,
                             .end = _leaf->RowCount(),
                             .unshredded = &sub.column});
    } else if (sub.index == kShredded) {
      _row_groups.back().shredded = &sub.column;
    }
  });
}

const StoredField::RowGroup& StoredField::RowGroupOf(uint64_t row) const {
  return *std::prev(absl::c_upper_bound(
    _row_groups, row,
    [](uint64_t row, const RowGroup& group) { return row < group.begin; }));
}

StoredField::Node StoredField::Descend(const RowGroup& group) const {
  SDB_ASSERT(group.shredded);
  Node node{.column = group.shredded, .typed_keys = 0};
  for (const auto& key : _keys) {
    const auto& typed = TypedValues(*node.column);
    if (!IsWrapped(typed)) {
      break;
    }
    const auto field =
      duckdb::VariantUtils::FindTypedField(typed.Type(), key.key);
    if (!field.IsValid()) {
      break;
    }
    node.column = &typed.StructField(field.GetIndex());
    ++node.typed_keys;
  }
  return node;
}

StoredField::Values StoredField::ValuesIn(const RowGroup& group) const {
  const auto node = Descend(group);
  if (node.typed_keys < _keys.size()) {
    const auto* leftovers = Leftovers(*node.column);
    return {.column = leftovers,
            .typed_keys = node.typed_keys,
            .has_leftovers = leftovers != nullptr};
  }
  const auto& typed = TypedValues(*node.column);
  const bool has_leftovers = HasLeftovers(*node.column);
  return {
    .column = has_leftovers || typed.Type().IsNested() ? node.column : &typed,
    .typed_keys = node.typed_keys,
    .has_leftovers = has_leftovers,
  };
}

void StoredField::Locate(uint64_t row, const duckdb::LogicalType& type,
                         BlockBounds& bounds) const {
  const auto take = [&](const duckdb::BaseStatistics& stats) {
    bounds.stats = &stats;
    if (stats.GetType() != type) {
      bounds.derived =
        type.id() == duckdb::LogicalTypeId::VARIANT
          ? duckdb::VariantStats::WrapExtractedFieldAsVariant(
              _leaf->MergedStatistics(), stats)
          : duckdb::CastStatistics::TryPropagate(stats, stats.GetType(), type);
      bounds.stats = bounds.derived.get();
    }
  };
  if (_keys.empty() || _row_groups.empty()) {
    if (_leaf->Type().IsNested()) {
      bounds.window = {.end = _leaf->RowCount()};
      bounds.stats = nullptr;
      return;
    }
    bounds.window = _leaf->Locate(row, bounds.window);
    take(_leaf->DataBlocks()[bounds.window.block].statistics);
    return;
  }
  const auto& group = RowGroupOf(row);
  bounds.window = {.begin = group.begin, .end = group.end};
  bounds.stats = nullptr;
  if (!group.shredded) {
    return;
  }
  const auto node = Descend(group);
  const auto& stats = node.column->MergedStatistics();
  if (node.typed_keys < _keys.size() ||
      !duckdb::VariantShreddedStats::IsFullyShredded(stats)) {
    return;
  }
  const auto& typed = TypedValues(*node.column);
  if (typed.Type().IsNested()) {
    take(stats);
    return;
  }
  const auto block = typed.Locate(row - group.begin);
  bounds.window = {.begin = group.begin + block.begin,
                   .end = group.begin + block.end};
  take(typed.DataBlocks()[block.block].statistics);
}

uint64_t StoredField::CollectBlocks(uint64_t first, uint64_t last,
                                    std::vector<duckdb::FileRange>& out) const {
  if (_row_groups.empty() || _keys.empty() || first >= _leaf->RowCount()) {
    return _leaf->CollectBlocks(first, last, out);
  }
  last = std::min(last, _leaf->RowCount() - 1);
  uint64_t end = 0;
  for (auto row = first; row <= last;) {
    const auto& group = RowGroupOf(row);
    const auto group_last = std::min(last, group.end - 1);
    if (!group.shredded) {
      end = _leaf->CollectBlocks(row, group_last, out);
    } else {
      end = group.end - group.begin;
      const auto collect = [&](const ColumnReader& column) {
        end =
          std::min(end, column.CollectBlocks(row - group.begin,
                                             group_last - group.begin, out));
      };
      const auto values = ValuesIn(group);
      if (values.column) {
        collect(*values.column);
      }
      if (values.has_leftovers) {
        collect(*group.unshredded);
      }
      end += group.begin;
    }
    row = group.end;
  }
  return end;
}

}  // namespace irs
