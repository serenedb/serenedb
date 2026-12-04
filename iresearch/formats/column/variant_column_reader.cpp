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

#include <duckdb/common/types.hpp>
#include <duckdb/common/vector/struct_vector.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/function/scalar/variant_utils.hpp>
#include <duckdb/storage/statistics/variant_stats.hpp>
#include <duckdb/storage/table/variant_column_data.hpp>
#include <memory>
#include <utility>

#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

bool Live(const VariantRgScan& rg) noexcept {
  return rg.unshredded || rg.shredded || rg.leaf || rg.intermediate;
}

MemoryArena& RgArena(VariantScanState& vs, VariantRgScan& rg) noexcept {
  if (!Live(rg)) {
    rg.arena = vs.arenas.ActiveIndex();
  }
  return vs.arenas.At(rg.arena);
}

void DropRgs(VariantScanState& vs) noexcept {
  uint8_t held = 0;
  for (const auto& rg : vs.rgs) {
    if (Live(rg)) {
      held = static_cast<uint8_t>(held | BlockArenas::Bit(rg.arena));
    }
  }
  if (vs.arenas.Stale(held)) {
    vs.arenas.Drop(held);
  }
}

}  // namespace

VariantColumnReader::VariantColumnReader(field_id id, duckdb::LogicalType type,
                                         const ColumnReader* validity,
                                         std::span<const VariantRgMeta> rgs,
                                         uint64_t file_id, MemoryArena& arena)
  : ColumnReader{arena, id, std::move(type), {}, validity, {}},
    _variant_rgs{arena, rgs.size()} {
  const std::span<uint64_t> offsets{arena.Allocate<uint64_t>(rgs.size() + 1),
                                    rgs.size() + 1};
  offsets[0] = 0;
  ArenaAppender<SubColumn> sub_columns{arena};
  auto stats = duckdb::VariantStats::CreateEmpty(_type);
  for (size_t i = 0; i != rgs.size(); ++i) {
    const auto& rg = rgs[i];
    auto& vrg = _variant_rgs[i];
    vrg.unshredded = Make(std::move(*rg.unshredded), file_id, arena);
    auto rg_s = duckdb::VariantStats::CreateEmpty(_type);
    duckdb::VariantStats::SetUnshreddedStats(
      rg_s, vrg.unshredded->MergedStatistics());
    sub_columns.emplace_back(*vrg.unshredded, 1, _row_count);
    if (rg.shredded) {
      vrg.shredded = Make(std::move(*rg.shredded), file_id, arena);
      duckdb::child_list_t<duckdb::LogicalType> intermediate_children;
      intermediate_children.emplace_back("unshredded", vrg.unshredded->Type());
      intermediate_children.emplace_back("shredded", vrg.shredded->Type());
      vrg.intermediate_type =
        duckdb::LogicalType::STRUCT(std::move(intermediate_children));
      duckdb::VariantStats::SetShreddedStats(rg_s,
                                             vrg.shredded->MergedStatistics());
      sub_columns.emplace_back(*vrg.shredded, 2, _row_count);
    } else {
      duckdb::VariantStats::MarkAsNotShredded(rg_s);
    }
    stats.Merge(rg_s);
    _row_count += rg.row_count;
    offsets[i + 1] = _row_count;
  }
  _variant_offsets = offsets;
  _row_group_columns = sub_columns.Finish();
  FinishStats(std::move(stats));
}

void VariantColumnReader::CollectBlocks(
  uint64_t first, uint64_t last, TrackedVector<duckdb::FileRange>& out) const {
  ColumnReader::CollectBlocks(first, last, out);
  if (first >= _row_count) {
    return;
  }
  const auto count = std::min(last, _row_count - 1) - first + 1;
  ForEachVariantRun(
    first, count,
    [&](size_t rg, duckdb::idx_t local, duckdb::idx_t run, duckdb::idx_t) {
      const auto& vrg = _variant_rgs[rg];
      vrg.unshredded->CollectBlocks(local, local + run - 1, out);
      if (vrg.shredded) {
        vrg.shredded->CollectBlocks(local, local + run - 1, out);
      }
    });
}

void VariantColumnReader::NewOutputVector(ScanState& s) const {
  ColumnReader::NewOutputVector(s);
  auto* variant = VariantOf(s);
  if (!variant) {
    return;
  }
  for (size_t i = 0; i < variant->rgs.size(); ++i) {
    auto& vs = variant->rgs[i];
    if (_variant_offsets[i + 1] <= variant->cursor) {
      vs.unshredded = nullptr;
      vs.shredded = nullptr;
      vs.intermediate = nullptr;
      continue;
    }
    if (vs.unshredded) {
      ResetOutput(*_variant_rgs[i].unshredded, *vs.unshredded);
    }
    if (vs.shredded) {
      ResetOutput(*_variant_rgs[i].shredded, *vs.shredded);
    }
  }
  DropRgs(*variant);
}

void VariantColumnReader::SeekVariantRg(ScanState& s, size_t rg,
                                        duckdb::idx_t target_local) const {
  const auto& rg_meta = _variant_rgs[rg];
  auto& vs = VariantState(s);
  auto& vstate = vs.rgs[rg];
  if (!vstate.unshredded) {
    auto& arena = RgArena(vs, vstate);
    vstate.unshredded =
      arena.Make<ScanState>(rg_meta.unshredded->InitScan(s.ctx));
    if (rg_meta.shredded) {
      vstate.shredded =
        arena.Make<ScanState>(rg_meta.shredded->InitScan(s.ctx));
    }
    vstate.local_pos = 0;
  }
  if (target_local > vstate.local_pos) {
    const auto skip =
      static_cast<duckdb::idx_t>(target_local - vstate.local_pos);
    rg_meta.unshredded->Skip(*vstate.unshredded, skip);
    if (rg_meta.shredded) {
      rg_meta.shredded->Skip(*vstate.shredded, skip);
    }
    vstate.local_pos = target_local;
  }
}

const ColumnReader* VariantColumnReader::FindShreddedLeaf(
  const ColumnReader& node, std::span<const std::string_view> path) {
  if (!duckdb::VariantShreddedStats::IsFullyShredded(node.MergedStatistics())) {
    return nullptr;
  }
  if (path.empty()) {
    if (node.Type().id() == duckdb::LogicalTypeId::STRUCT) {
      const auto& tv =
        node.StructField(duckdb::VariantColumnData::TYPED_VALUE_INDEX);
      return tv.Type().IsNested() ? nullptr : &tv;
    }
    return node.Type().IsNested() ? nullptr : &node;
  }
  if (node.Type().id() != duckdb::LogicalTypeId::STRUCT) {
    return nullptr;
  }
  const auto& tv =
    node.StructField(duckdb::VariantColumnData::TYPED_VALUE_INDEX);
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
  std::span<bool> rg_leaf) const {
  SDB_ASSERT(rg_leaf.size() == _variant_rgs.size());
  if (path.empty() || _variant_rgs.empty()) {
    return false;
  }
  bool have = false;
  for (size_t i = 0; i < _variant_rgs.size(); ++i) {
    const auto& rg = _variant_rgs[i];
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
  auto& vs = VariantState(s);
  auto& vstate = vs.rgs[rg];
  if (!vstate.leaf) {
    vstate.leaf_reader = FindShreddedLeaf(*_variant_rgs[rg].shredded, path);
    SDB_ASSERT(vstate.leaf_reader);
    vstate.leaf =
      RgArena(vs, vstate).Make<ScanState>(vstate.leaf_reader->InitScan(s.ctx));
  }
  return {vstate.leaf_reader, vstate.leaf};
}

void VariantColumnReader::ReleaseLeavesBefore(ScanState& s,
                                              uint64_t row) const {
  auto* variant = VariantOf(s);
  if (!variant) {
    return;
  }
  auto& rgs = variant->rgs;
  for (size_t i = 0; i < rgs.size() && _variant_offsets[i + 1] <= row; ++i) {
    rgs[i].leaf = nullptr;
  }
  DropRgs(*variant);
}

void VariantColumnReader::ReconstructVariantRun(
  ScanState& s, size_t rg, duckdb::idx_t local_start, duckdb::idx_t run,
  duckdb::Vector& result, duckdb::idx_t out_off, bool in_place) const {
  const auto& rg_meta = _variant_rgs[rg];
  SeekVariantRg(s, rg, local_start);
  auto& vs = VariantState(s);
  auto& vstate = vs.rgs[rg];

  if (!rg_meta.shredded) {
    rg_meta.unshredded->ScanCount(*vstate.unshredded, result, run, out_off);
  } else {
    if (!vstate.intermediate) {
      vstate.intermediate =
        RgArena(vs, vstate).Make<VectorScratch>(rg_meta.intermediate_type);
    }
    auto& intermediate = vstate.intermediate->Reset();
    auto& entries = duckdb::StructVector::GetEntries(intermediate);
    rg_meta.unshredded->ScanCount(*vstate.unshredded, entries[0], run, 0);
    rg_meta.shredded->ScanCount(*vstate.shredded, entries[1], run, 0);
    duckdb::FlatVector::SetSize(intermediate, run);
    if (in_place) {
      duckdb::VariantUtils::UnshredVariantData(intermediate, result, run);
    } else {
      if (!vs.scratch) {
        vs.scratch.emplace(result.GetType());
      }
      auto& scratch = vs.scratch->Reset();
      duckdb::VariantUtils::UnshredVariantData(intermediate, scratch, run);
      duckdb::VectorOperations::Copy(scratch, result, run, 0, out_off);
    }
  }
  vstate.local_pos += run;
}

duckdb::idx_t VariantColumnReader::Scan(ScanState& s, duckdb::Vector& result,
                                        duckdb::idx_t count) const {
  NewOutputVector(s);
  return ScanRuns(s, result, count, /*result_offset=*/0, /*fresh=*/true);
}

duckdb::idx_t VariantColumnReader::ScanCount(
  ScanState& s, duckdb::Vector& result, duckdb::idx_t count,
  duckdb::idx_t result_offset) const {
  return ScanRuns(s, result, count, result_offset, /*fresh=*/false);
}

duckdb::idx_t VariantColumnReader::ScanRuns(ScanState& s,
                                            duckdb::Vector& result,
                                            duckdb::idx_t count,
                                            duckdb::idx_t result_offset,
                                            bool fresh) const {
  if (count == 0) {
    return 0;
  }
  auto& vs = VariantState(s);
  ForEachVariantRun(vs.cursor, count,
                    [&](size_t rg, duckdb::idx_t local_start, duckdb::idx_t run,
                        duckdb::idx_t done) {
                      ReconstructVariantRun(s, rg, local_start, run, result,
                                            result_offset + done,
                                            fresh && run == count);
                    });
  if (_validity) {
    _validity->ColumnReader::ScanCount(s.child_states[0], result, count,
                                       result_offset);
  }
  vs.cursor += count;
  return count;
}

void VariantColumnReader::Skip(ScanState& s, duckdb::idx_t count) const {
  if (count == 0) {
    return;
  }
  if (_validity) {
    _validity->ColumnReader::Skip(s.child_states[0], count);
  }
  auto& vs = VariantState(s);
  ForEachVariantRun(vs.cursor, count,
                    [&](size_t rg, duckdb::idx_t local_start, duckdb::idx_t run,
                        duckdb::idx_t /*done*/) {
                      if (_variant_offsets[rg] + local_start + run !=
                          _variant_offsets[rg + 1]) {
                        SeekVariantRg(s, rg, local_start + run);
                      }
                    });
  vs.cursor += count;
}

}  // namespace irs
