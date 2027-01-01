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

#pragma once

#include <memory>
#include <string_view>

#include "iresearch/types/geometry_crs.hpp"

namespace duckdb {

//! Try to identify a CRS from a string
//! If the string is unable to be identified as one of the registered
//! coordinates systems, and
//! - IS NOT a complete CRS definition, returns nullptr
//! - IS a complete CRS definition (e.g. PROJJSON or WKT2), returns the CRS as
//! is. Otherwise, returns the identified CRS in the most compact form
//! possible (AUTH:CODE > SRID > PROJJSON > WKT2)
std::unique_ptr<CoordinateReferenceSystem> TryIdentifyCoordinateSystem(
  std::string_view source_crs);

//! Try to convert the CRS to another format
//! Returns nullptr if no conversion could be performed
std::unique_ptr<CoordinateReferenceSystem> TryConvertCoordinateSystem(
  const CoordinateReferenceSystem& source_crs,
  CoordinateReferenceSystemType target_type);

}  // namespace duckdb
