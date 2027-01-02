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

#include "iresearch/index/column_extract.hpp"

#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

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
  return std::move(steps.front());
}

}  // namespace

const irs::ColumnReader* DirectExtractLeaf(
  const irs::ColumnReader& column, const ExtractPath& path,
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

ExtractBinding::ExtractBinding(const irs::ColumnReader& column,
                               irs::ReadContext& ctx, const ExtractPath& path,
                               const duckdb::LogicalType& scan_type,
                               duckdb::ClientContext& context,
                               SharedVariants& shared)
  : _leaf{LeafOf(column, path)},
    _ctx{ctx},
    _path{path},
    _scan_type{scan_type},
    _context{context} {
  if (_leaf.Type().id() == duckdb::LogicalTypeId::VARIANT) {
    _variant = std::make_unique<VariantFieldReader>(
      _leaf, ctx, path.variant_keys, scan_type, context, shared);
  } else {
    SDB_ASSERT(path.variant_keys.empty());
    _state = _leaf.InitScan(ctx);
  }
}

void ExtractBinding::Read(const SelectedRows& rows, duckdb::Vector& out,
                          duckdb::idx_t at, bool entire) {
  if (rows.count == 0) {
    return;
  }
  if (_variant) {
    _variant->Read(rows, out, at, entire);
    return;
  }
  const auto gather = [&](duckdb::Vector& target, duckdb::idx_t at,
                          bool entire) {
    column_internal::GatherSelected(_leaf, _state, rows.anchor, rows.sel,
                                    rows.count, rows.span, target, at, entire);
  };
  if (_path.field_type == _scan_type) {
    SDB_ASSERT(
      duckdb::FlatVector::Validity(out).CheckAllValid(at + rows.count, at),
      "columnstore extract leaf requires an all-valid target; "
      "validity codec AND-combines into out");
    gather(out, at, entire);
    return;
  }
  auto& fields = ResetScratch(_scratch, _path.field_type);
  gather(fields, 0, true);
  if (entire && at == 0) {
    duckdb::VectorOperations::Cast(_context, fields, out, rows.count);
    return;
  }
  auto& casted = ResetScratch(_casted, _scan_type);
  duckdb::VectorOperations::Cast(_context, fields, casted, rows.count);
  duckdb::VectorOperations::Copy(casted, out, rows.count, 0, at);
}

FieldBounds ExtractBinding::BoundsAt(uint64_t row) const {
  if (_variant) {
    return _variant->BoundsAt(
      row, IndexOf({.variant_keys = _path.variant_keys}, _scan_type));
  }
  if (_leaf.Type().IsNested()) {
    return {.window = {.end = _leaf.RowCount()}};
  }
  const auto window = _leaf.Locate(row, {});
  return {
    .window = window,
    .stats = duckdb::CastStatistics::TryPropagate(
      _leaf.DataBlocks()[window.block].statistics, _path.field_type,
      _scan_type),
  };
}

void ExtractBinding::Rewind() {
  if (_variant) {
    _variant->Rewind();
  } else {
    _state = _leaf.InitScan(_ctx);
  }
}

}  // namespace irs
