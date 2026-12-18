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

#include "iresearch/formats/column/variant_column_reader.hpp"

#include <iresearch/common/types.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/function/scalar/variant_utils.hpp>
#include <iresearch/storage/statistics/variant_stats.hpp>
#include <memory>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace irs {

VariantColumnReader::VariantColumnReader(field_id id, duckdb::LogicalType type,
                                         std::unique_ptr<ColumnReader> validity,
                                         std::span<const RowGroupMeta> rgs,
                                         uint64_t cache_id)
  : RowGroupColumnReader{id, std::move(type), std::move(validity), rgs.size()} {
  _intermediate_types.reserve(rgs.size());
  auto stats = duckdb::VariantStats::CreateEmpty(_type);
  irs::containers::ReserveMore(_row_group_columns, rgs.size());
  for (const auto& rg : rgs) {
    RowGroup parts;
    parts.unshredded = Make(*rg.unshredded, cache_id);
    auto rg_s = duckdb::VariantStats::CreateEmpty(_type);
    duckdb::VariantStats::SetUnshreddedStats(
      rg_s, parts.unshredded->MergedStatistics());
    auto& intermediate_type = _intermediate_types.emplace_back();
    if (rg.shredded) {
      parts.shredded = Make(*rg.shredded, cache_id);
      duckdb::child_list_t<duckdb::LogicalType> intermediate_children;
      intermediate_children.emplace_back("unshredded",
                                         parts.unshredded->Type());
      intermediate_children.emplace_back("shredded", parts.shredded->Type());
      intermediate_type =
        duckdb::LogicalType::STRUCT(std::move(intermediate_children));
      duckdb::VariantStats::SetShreddedStats(
        rg_s, parts.shredded->MergedStatistics());
    } else {
      duckdb::VariantStats::MarkAsNotShredded(rg_s);
    }
    stats.Merge(rg_s);
    AddRowGroup(std::move(parts), rg.row_count);
  }
  FinishStats(std::move(stats));
}

const ColumnReader* VariantColumnReader::FindShreddedLeaf(
  const ColumnReader& node, std::span<const std::string_view> path) {
  if (!duckdb::VariantShreddedStats::IsFullyShredded(node.MergedStatistics())) {
    return nullptr;
  }
  if (path.empty()) {
    if (node.Type().id() == duckdb::LogicalTypeId::STRUCT) {
      const auto& tv =
        node.StructField(duckdb::VariantStats::TYPED_VALUE_INDEX);
      return tv.Type().IsNested() ? nullptr : &tv;
    }
    return node.Type().IsNested() ? nullptr : &node;
  }
  if (node.Type().id() != duckdb::LogicalTypeId::STRUCT) {
    return nullptr;
  }
  const auto& tv = node.StructField(duckdb::VariantStats::TYPED_VALUE_INDEX);
  if (tv.Type().id() != duckdb::LogicalTypeId::STRUCT) {
    return nullptr;
  }
  const auto& fields = duckdb::StructType::GetChildTypes(tv.Type());
  for (size_t fi = 0; fi < fields.size(); ++fi) {
    if (path[0] == fields[fi].first.GetIdentifierName()) {
      return FindShreddedLeaf(tv.StructField(fi), path.subspan(1));
    }
  }
  return nullptr;
}

bool VariantColumnReader::ResolveUniformShreddedLeaf(
  std::span<const std::string_view> path, duckdb::LogicalType& leaf_type,
  std::vector<bool>& rg_leaf) const {
  rg_leaf.assign(_rgs.size(), false);
  if (path.empty() || _rgs.empty()) {
    return false;
  }
  bool have = false;
  for (size_t i = 0; i < _rgs.size(); ++i) {
    const auto& rg = _rgs[i];
    const ColumnReader* leaf =
      rg.shredded ? FindShreddedLeaf(*rg.shredded, path) : nullptr;
    if (!leaf) {
      continue;
    }
    if (!have) {
      leaf_type = leaf->Type();
      have = true;
    } else if (leaf->Type() != leaf_type) {
      return false;
    }
    rg_leaf[i] = true;
  }
  return have;
}

std::pair<const ColumnReader*, ColumnReader::ScanState*>
VariantColumnReader::ShreddedLeafScan(
  ScanState& s, size_t rg, std::span<const std::string_view> path) const {
  auto& rs = RowGroups(s).rgs[rg];
  if (!rs.leaf) {
    rs.leaf_reader = FindShreddedLeaf(*_rgs[rg].shredded, path);
    SDB_ASSERT(rs.leaf_reader);
    rs.leaf = std::make_unique<ScanState>(rs.leaf_reader->InitScan(s.ctx));
  }
  return {rs.leaf_reader, rs.leaf.get()};
}

void VariantColumnReader::ReleaseLeavesBefore(ScanState& s,
                                              uint64_t row) const {
  if (!s.row_groups) {
    return;
  }
  auto& rgs = s.row_groups->rgs;
  for (size_t i = 0; i < rgs.size() && _rg_offsets[i + 1] <= row; ++i) {
    rgs[i].leaf.reset();
  }
}

void VariantColumnReader::ScanRun(ScanState& s, size_t rg,
                                  duckdb::idx_t local_start, duckdb::idx_t run,
                                  duckdb::Vector& result, duckdb::idx_t out_off,
                                  bool in_place) const {
  const auto& parts = _rgs[rg];
  SeekRowGroup(s, rg, local_start);
  auto& vs = *s.row_groups;
  auto& rs = vs.rgs[rg];

  if (!parts.shredded) {
    parts.unshredded->ScanCount(*rs.unshredded, result, run, out_off);
  } else {
    auto& intermediate = ResetScratch(rs.intermediate, _intermediate_types[rg]);
    auto& entries = duckdb::StructVector::GetEntries(intermediate);
    parts.unshredded->ScanCount(*rs.unshredded, entries[0], run, 0);
    parts.shredded->ScanCount(*rs.shredded, entries[1], run, 0);
    duckdb::FlatVector::SetSize(intermediate, run);
    if (in_place) {
      duckdb::VariantUtils::UnshredVariantData(intermediate, result, run);
    } else {
      auto& scratch = ResetScratch(vs.scratch, result.GetType());
      duckdb::VariantUtils::UnshredVariantData(intermediate, scratch, run);
      duckdb::VectorOperations::Copy(scratch, result, run, 0, out_off);
    }
  }
  rs.local_pos += run;
}

}  // namespace irs
