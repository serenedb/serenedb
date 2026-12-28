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

#pragma once

#include <iresearch/common/types/geometry_crs.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>

namespace sdb::connector {

// Validate that a GEOMETRY-typed value or column declares a CRS84-compatible
// CRS; throws THROW_SQL_ERROR with `subject` as the message prefix (e.g.
// "Column 'foo'", "GEOMETRY constant"). Single point of truth for the CRS
// contract: future enhancements (proper PROJJSON-aware comparison, override
// knobs, etc.) live here.
inline void ValidateGeometryCRS84(const duckdb::LogicalType& type,
                                  std::string_view subject) {
  const auto* crs = duckdb::GeoType::GetCRS(type);
  if (!crs) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(subject,
                            ": GEOMETRY type has no CRS attached; declare it "
                            "with ::GEOMETRY('OGC:CRS84')"));
  }
  if (!crs->IsWgs84()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(subject, ": GEOMETRY type has invalid CRS '",
              crs->GetIdentifier(),
              "'; only CRS84 is supported (EPSG:4326, OGC:CRS84, 4326)"));
  }
}

}  // namespace sdb::connector
