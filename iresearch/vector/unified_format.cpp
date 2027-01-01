////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/vector/unified_format.hpp"

#include "iresearch/vector/buffer.hpp"

namespace duckdb {

UnifiedVectorFormat::UnifiedVectorFormat(UnifiedVectorFormat&& other) noexcept
  : sel(nullptr), data(nullptr), physical_type(PhysicalType::INVALID) {
  bool refers_to_self = other.sel == &other.owned_sel;
  std::swap(sel, other.sel);
  std::swap(data, other.data);
  std::swap(validity, other.validity);
  std::swap(owned_sel, other.owned_sel);
  std::swap(physical_type, other.physical_type);
  if (refers_to_self) {
    sel = &owned_sel;
  }
}

UnifiedVectorFormat& UnifiedVectorFormat::operator=(
  UnifiedVectorFormat&& other) noexcept {
  bool refers_to_self = other.sel == &other.owned_sel;
  std::swap(sel, other.sel);
  std::swap(data, other.data);
  std::swap(validity, other.validity);
  std::swap(owned_sel, other.owned_sel);
  std::swap(physical_type, other.physical_type);
  if (refers_to_self) {
    sel = &owned_sel;
  }
  return *this;
}

idx_t UnifiedVectorFormat::SelectValid(const SelectionVector& rows,
                                       const idx_t count,
                                       SelectionVector& valid) const {
  if (!rows.IsSet() && !sel->IsSet()) {
    return valid.SelectMask(validity.GetData(), count);
  }
  idx_t valid_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto row = rows.get_index(i);
    valid.AppendIf(valid_count, row,
                   validity.RowIsValidUnsafe(sel->get_index(row)));
  }
  return valid_count;
}

}  // namespace duckdb
