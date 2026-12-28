////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/vector/unified_vector_format.hpp"

#include "iresearch/common/types/vector_buffer.hpp"

namespace duckdb {

UnifiedVectorFormat::UnifiedVectorFormat()
  : sel(nullptr), data(nullptr), physical_type(PhysicalType::INVALID) {}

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

}  // namespace duckdb
