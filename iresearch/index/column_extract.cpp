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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <memory>
#include <span>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/variant_reader.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {
namespace {

const duckdb::LogicalType& VariantType() {
  static const auto kType = duckdb::LogicalType::VARIANT();
  return kType;
}

size_t FindStructFieldIndex(const duckdb::LogicalType& struct_type,
                            std::string_view field) {
  const auto& fields = duckdb::StructType::GetChildTypes(struct_type);
  for (size_t i = 0; i < fields.size(); ++i) {
    if (absl::EqualsIgnoreCase(field, fields[i].first.GetIdentifierName())) {
      return i;
    }
  }
  return fields.size();
}

duckdb::Vector& GatherScratch(
  std::unique_ptr<irs::ColumnReader::VectorScratch>& slot,
  const duckdb::LogicalType& type) {
  auto& scratch = ResetScratch(slot, type);
  duckdb::FlatVector::ValidityMutable(scratch).Reset();
  return scratch;
}

}  // namespace

const irs::ColumnReader* DirectExtractLeaf(
  const irs::ColumnReader& column, std::span<const std::string_view> path,
  const duckdb::LogicalType& scan_type) {
  const auto* leaf = &column;
  for (const auto field : path) {
    if (leaf->Type().id() != duckdb::LogicalTypeId::STRUCT) {
      return nullptr;
    }
    const auto idx = FindStructFieldIndex(leaf->Type(), field);
    if (idx >= leaf->StructFieldCount()) {
      return nullptr;
    }
    leaf = &leaf->StructField(idx);
  }
  return leaf->Type() == scan_type ? leaf : nullptr;
}

void ExtractBinding::Bind(const irs::ColumnReader& column,
                          irs::ReadContext& ctx,
                          std::span<const std::string_view> path,
                          const duckdb::LogicalType& scan_type,
                          duckdb::ClientContext* context) {
  _reader = &column;
  _state = std::make_unique<irs::ColumnReader::ScanState>(column.InitScan(ctx));
  _extract_path = path;
  _extract_scan_type = scan_type;
  _context = context;
  Resolve();
}

void ExtractBinding::Resolve() {
  const auto* leaf = _reader;
  auto* leaf_st = _state.get();
  for (size_t pi = 0; pi < _extract_path.size(); ++pi) {
    if (leaf->Type().id() == duckdb::LogicalTypeId::VARIANT) {
      _extract_kind = ExtractKind::Variant;
      _variant_skip = pi;
      _leaf_reader = leaf;
      _leaf_state = leaf_st;
      return;
    }
    if (leaf->Type().id() != duckdb::LogicalTypeId::STRUCT) {
      _extract_kind = ExtractKind::AllNull;
      return;
    }
    const size_t idx = FindStructFieldIndex(leaf->Type(), _extract_path[pi]);
    if (idx >= leaf->StructFieldCount()) {
      _extract_kind = ExtractKind::AllNull;
      return;
    }
    leaf = &leaf->StructField(idx);
    leaf_st = &leaf_st->child_states[idx + 1];
  }
  _leaf_reader = leaf;
  _leaf_state = leaf_st;
  if (leaf->Type().id() == duckdb::LogicalTypeId::VARIANT) {
    _extract_kind = ExtractKind::Variant;
    _variant_skip = _extract_path.size();
  } else {
    _extract_kind = ExtractKind::ScalarLeaf;
    _leaf_scalar = !leaf->Type().IsNested();
  }
}

const std::vector<duckdb::VariantPathComponent>& ExtractBinding::Components()
  const {
  if (!_components_built) {
    _components.reserve(_extract_path.size());
    for (const auto& field : _extract_path) {
      _components.emplace_back(field);
    }
    _components_built = true;
  }
  return _components;
}

const std::vector<duckdb::VariantPathComponent>&
ExtractBinding::ComponentsSuffix(size_t skip) const {
  const auto& all = Components();
  if (skip == 0) {
    return all;
  }
  if (skip >= all.size()) {
    static const std::vector<duckdb::VariantPathComponent> kEmpty;
    return kEmpty;
  }
  if (!_components_suffix_built || _components_suffix_skip != skip) {
    _components_suffix.assign(all.begin() + static_cast<std::ptrdiff_t>(skip),
                              all.end());
    _components_suffix_skip = skip;
    _components_suffix_built = true;
  }
  return _components_suffix;
}

void ExtractBinding::MaterializeRows(DocRows rows, duckdb::Vector& out_vec,
                                     duckdb::idx_t at, bool entire) const {
  SDB_ASSERT(_context);
  ExtractPath(rows, out_vec, at, /*contiguous=*/false,
              /*entire=*/entire && at == 0);
}

void ExtractBinding::MaterializeContiguous(uint64_t start_row,
                                           duckdb::idx_t count,
                                           duckdb::Vector& out_vec) const {
  SDB_ASSERT(_context);
  ExtractPath(irs::IotaRange{start_row, count}, out_vec, 0,
              /*contiguous=*/true, /*entire=*/true);
}

template<typename Rows>
void ExtractBinding::ExtractPath(const Rows& rows, duckdb::Vector& out_vec,
                                 duckdb::idx_t at, bool contiguous,
                                 bool entire) const {
  const auto n = static_cast<duckdb::idx_t>(rows.size());
  SDB_ASSERT(n <= STANDARD_VECTOR_SIZE);
  if (n == 0) {
    return;
  }
  switch (_extract_kind) {
    case ExtractKind::AllNull:
      duckdb::FlatVector::ValidityMutable(out_vec).SetInvalidRange(at, at + n);
      return;
    case ExtractKind::Variant:
      VariantExtract(rows, out_vec, at, contiguous, entire);
      return;
    case ExtractKind::ScalarLeaf:
      ExtractLeaf(rows, out_vec, at, contiguous, entire);
      return;
  }
}

template<typename Rows>
void ExtractBinding::ExtractLeaf(const Rows& rows, duckdb::Vector& out_vec,
                                 duckdb::idx_t at, bool contiguous,
                                 bool entire) const {
  const auto n = static_cast<duckdb::idx_t>(rows.size());
  const auto& scan_type = _extract_scan_type;
  auto& leaf = *_leaf_reader;
  auto& leaf_state = *_leaf_state;
  const bool fastpath =
    contiguous && _leaf_scalar &&
    leaf.GatherCursor(leaf_state) == static_cast<uint64_t>(rows[0]);
  if (leaf.Type() == scan_type) {
    SDB_ASSERT(duckdb::FlatVector::Validity(out_vec).CheckAllValid(at + n, at),
               "columnstore extract leaf requires an all-valid target; "
               "validity codec AND-combines into out_vec");
    if (fastpath) {
      leaf.Scan(leaf_state, out_vec, n);
    } else {
      irs::column_internal::GatherRows(leaf, leaf_state, rows, out_vec, at,
                                       entire);
    }
    return;
  }
  auto& scratch = GatherScratch(_scratch, leaf.Type());
  if (fastpath) {
    leaf.Scan(leaf_state, scratch, n);
  } else {
    irs::column_internal::GatherRows(leaf, leaf_state, rows, scratch, 0,
                                     /*whole_output=*/true);
  }
  PlaceCast(scratch, scan_type, out_vec, at, n, _casted, entire);
}

namespace {

struct SelRows {
  uint64_t start;
  const duckdb::SelectionVector* sel;
  duckdb::idx_t first;
  duckdb::idx_t n;

  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept {
    return start + sel->get_index(first + i);
  }
};

DocRows Sub(DocRows rows, size_t i, size_t n) {
  return DocRows{rows.docs.subspan(i, n)};
}
irs::IotaRange Sub(irs::IotaRange rows, size_t i, size_t n) {
  return irs::IotaRange{rows.start + i, n};
}
SelRows Sub(SelRows rows, size_t i, size_t n) {
  return SelRows{rows.start, rows.sel, rows.first + i,
                 static_cast<duckdb::idx_t>(n)};
}

template<typename Rows>
struct Shifted {
  Rows rows;
  uint64_t shift;
  size_t size() const noexcept { return rows.size(); }
  uint64_t operator[](size_t k) const noexcept {
    return static_cast<uint64_t>(rows[k]) - shift;
  }
};

}  // namespace

template<typename Rows>
void ExtractBinding::VariantExtract(const Rows& rows, duckdb::Vector& out_vec,
                                    duckdb::idx_t at, bool contiguous,
                                    bool entire) const {
  const auto n = static_cast<duckdb::idx_t>(rows.size());
  const auto& scan_type = _extract_scan_type;
  const bool variant_out = scan_type.id() == duckdb::LogicalTypeId::VARIANT;
  SDB_ASSERT(_leaf_reader->Type().id() == duckdb::LogicalTypeId::VARIANT);
  const auto& column = *_leaf_reader;
  auto& variant_state = *_leaf_state;
  const size_t skip = _variant_skip;

  const auto remaining =
    _extract_path.subspan(std::min<size_t>(skip, _extract_path.size()));

  duckdb::LogicalType leaf_type;
  if (!variant_out &&
      column.CachedUniformShreddedLeaf(variant_state, remaining, leaf_type)) {
    const auto& variant_col =
      static_cast<const irs::VariantColumnReader&>(column);
    if (at == 0 && n != 0) {
      variant_col.ReleaseLeavesBefore(variant_state,
                                      static_cast<uint64_t>(rows[0]));
    }
    const bool direct = leaf_type == scan_type;
    duckdb::idx_t i = 0;
    while (i < n) {
      const auto rg = variant_col.VariantRgSpan(static_cast<uint64_t>(rows[i]));
      duckdb::idx_t j = i + 1;
      while (j < n && static_cast<uint64_t>(rows[j]) < rg.end) {
        ++j;
      }
      const auto glen = j - i;
      const auto out_off = at + i;
      const bool entire_group =
        (contiguous || entire) && out_off == 0 && glen == n;
      if (variant_col.RgLeafOk(variant_state, rg.block)) {
        const auto [leaf, leaf_scan] =
          variant_col.ShreddedLeafScan(variant_state, rg.block, remaining);
        const Shifted<Rows> local{Sub(rows, i, glen), rg.begin};
        if (direct) {
          irs::column_internal::GatherRows(*leaf, *leaf_scan, local, out_vec,
                                           out_off, entire_group);
        } else {
          auto& scratch = GatherScratch(_scratch, leaf_type);
          irs::column_internal::GatherRows(*leaf, *leaf_scan, local, scratch, 0,
                                           /*whole_output=*/true);
          PlaceCast(scratch, scan_type, out_vec, out_off, glen, _casted,
                    entire_group);
        }
      } else {
        auto& variant = GatherScratch(_variant, VariantType());
        irs::column_internal::GatherRows(variant_col, variant_state,
                                         Sub(rows, i, glen), variant, 0,
                                         /*whole_output=*/true);
        auto& extracted = ResetScratch(_extracted, VariantType());
        duckdb::VariantUtils::VariantExtract(variant, ComponentsSuffix(skip),
                                             extracted, glen);
        PlaceCast(extracted, scan_type, out_vec, out_off, glen, _casted,
                  entire_group);
      }
      i = j;
    }
    return;
  }

  auto& variant = GatherScratch(_variant, VariantType());
  irs::column_internal::GatherRows(column, variant_state, rows, variant, 0);

  const bool direct_out = variant_out && entire && at == 0;
  auto& extracted =
    direct_out ? out_vec : ResetScratch(_extracted, VariantType());
  duckdb::VariantUtils::VariantExtract(variant, ComponentsSuffix(skip),
                                       extracted, n);

  if (variant_out) {
    if (!direct_out) {
      duckdb::VectorOperations::Copy(extracted, out_vec, n, 0, at);
    }
    return;
  }
  PlaceCast(extracted, scan_type, out_vec, at, n, _casted, entire && at == 0);
}

void ExtractBinding::PlaceCast(
  duckdb::Vector& src, const duckdb::LogicalType& scan_type,
  duckdb::Vector& out_vec, duckdb::idx_t at, duckdb::idx_t n,
  std::unique_ptr<irs::ColumnReader::VectorScratch>& slot, bool entire) const {
  if (entire && at == 0) {
    duckdb::VectorOperations::Cast(*_context, src, out_vec, n);
    return;
  }
  auto& casted = ResetScratch(slot, scan_type);
  duckdb::VectorOperations::Cast(*_context, src, casted, n);
  duckdb::VectorOperations::Copy(casted, out_vec, n, 0, at);
}

void ExtractBinding::MaterializeSelected(uint64_t start_row,
                                         const duckdb::SelectionVector& sel,
                                         duckdb::idx_t survivors,
                                         duckdb::Vector& out_vec) const {
  SDB_ASSERT(_context);
  ExtractPath(SelRows{start_row, &sel, 0, survivors}, out_vec, 0,
              /*contiguous=*/false, /*entire=*/true);
}

void ReadRows(const SegmentReader& columns, const ColumnReader& column,
              const ColumnstoreProjection& projection, ReadContext& ctx,
              duckdb::ClientContext* context, std::span<const doc_id_t> docs,
              duckdb::Vector& out, duckdb::idx_t at) {
  ctx.SetKeepsAtOnce();
  if (projection.IsExtract()) {
    ExtractBinding extract;
    extract.Bind(column, ctx, projection.extract_path,
                 projection.extract_scan_type, context);
    extract.MaterializeRows({docs}, out, at, false);
    return;
  }
  if (column_internal::IsSparse(column, docs.size(),
                                docs.back() - docs.front() + 1)) {
    ColumnReader::PointReader point{columns, column, false, projection.output};
    point.SetKeepsAtOnce();
    point.FetchRows(docs, out, at);
    return;
  }
  auto state = column.InitScan(ctx);
  state.column = projection.output;
  while (!docs.empty()) {
    const uint64_t first = docs.front();
    const auto end =
      std::min(first + STANDARD_VECTOR_SIZE, column.RowGroupEnd(first));
    const auto near = docs.first(absl::c_lower_bound(docs, end) - docs.begin());
    column_internal::GatherRows(column, state, DocRows{near}, out, at);
    docs = docs.subspan(near.size());
    at += near.size();
  }
}

}  // namespace irs
