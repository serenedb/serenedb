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

#include <string>
#include <string_view>

#include "iresearch/types/logical_type.hpp"

namespace duckdb {

//! The type of a `geoarrow.wkb` field with this metadata, which can name a
//! coordinate system
LogicalType GeoArrowType(std::string_view metadata);
std::string GeoArrowMetadata(const LogicalType& type);

}  // namespace duckdb
