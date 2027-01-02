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

duckdb::Vector& GatherScratch(
  std::unique_ptr<irs::ColumnReader::VectorScratch>& slot,
  const duckdb::LogicalType& type) {
  auto& scratch = ResetScratch(slot, type);
  duckdb::FlatVector::ValidityMutable(scratch).Reset();
  return scratch;
}

}  // namespace

const irs::ColumnReader* DirectExtractLeaf(
  const irs::ColumnReader& column, const ExtractPath& path,
  const duckdb::LogicalType& scan_type) {
  if (!path.variant_keys.empty()) {
    return nullptr;
  }
  const auto* leaf = &column;
  for (const auto field : path.struct_fields) {
    SDB_ASSERT(leaf->Type().id() == duckdb::LogicalTypeId::STRUCT);
    leaf = &leaf->StructField(field);
  }
  return leaf->Type() == scan_type ? leaf : nullptr;
}

void ExtractBinding::Bind(const irs::ColumnReader& column,
                          irs::ReadContext& ctx, const ExtractPath& path,
                          const duckdb::LogicalType& scan_type,
                          duckdb::ClientContext* context) {
  _state = std::make_unique<irs::ColumnReader::ScanState>(column.InitScan(ctx));
  _variant_keys = path.variant_keys;
  _field_type = path.field_type;
  _components.clear();
  _extract_scan_type = scan_type;
  _context = context;
  _leaf_reader = &column;
  _leaf_state = _state.get();
  for (const auto field : path.struct_fields) {
    SDB_ASSERT(_leaf_reader->Type().id() == duckdb::LogicalTypeId::STRUCT);
    _leaf_reader = &_leaf_reader->StructField(field);
    _leaf_state = &_leaf_state->child_states[field + 1];
  }
  const auto& leaf_type = _leaf_reader->Type();
  _leaf_variant = leaf_type.id() == duckdb::LogicalTypeId::VARIANT;
  _leaf_scalar = !leaf_type.IsNested();
  SDB_ASSERT(_leaf_variant || _variant_keys.empty());
}

const std::vector<duckdb::VariantPathComponent>& ExtractBinding::Components()
  const {
  if (_components.empty()) {
    _components.reserve(_variant_keys.size());
    for (const auto key : _variant_keys) {
      _components.emplace_back(key);
    }
  }
  return _components;
}

void ExtractBinding::MaterializeRows(DocRows rows, duckdb::Vector& out_vec,
                                     duckdb::idx_t at, bool entire) const {
  SDB_ASSERT(_context);
  Extract(rows, out_vec, at, /*contiguous=*/false,
          /*entire=*/entire && at == 0);
}

void ExtractBinding::MaterializeContiguous(uint64_t start_row,
                                           duckdb::idx_t count,
                                           duckdb::Vector& out_vec) const {
  SDB_ASSERT(_context);
  Extract(irs::IotaRange{start_row, count}, out_vec, 0,
          /*contiguous=*/true, /*entire=*/true);
}

template<typename Rows>
void ExtractBinding::Extract(const Rows& rows, duckdb::Vector& out_vec,
                             duckdb::idx_t at, bool contiguous,
                             bool entire) const {
  const auto n = static_cast<duckdb::idx_t>(rows.size());
  SDB_ASSERT(n <= STANDARD_VECTOR_SIZE);
  if (n == 0) {
    return;
  }
  if (_leaf_variant) {
    VariantExtract(rows, out_vec, at, contiguous, entire);
  } else {
    ExtractLeaf(rows, out_vec, at, contiguous, entire);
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
  if (_field_type == scan_type) {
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
  auto& scratch = GatherScratch(_scratch, _field_type);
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

  duckdb::LogicalType leaf_type;
  if (!variant_out && column.CachedUniformShreddedLeaf(
                        variant_state, _variant_keys, leaf_type)) {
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
          variant_col.ShreddedLeafScan(variant_state, rg.block, _variant_keys);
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
        duckdb::VariantUtils::VariantExtract(variant, Components(), extracted,
                                             glen);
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
  duckdb::VariantUtils::VariantExtract(variant, Components(), extracted, n);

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
  Extract(SelRows{start_row, &sel, 0, survivors}, out_vec, 0,
          /*contiguous=*/false, /*entire=*/true);
}

}  // namespace irs
