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

#include <cstdint>
#include <string_view>

#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/projection.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

irs::geo::ProjectionSpec ProjectionOf(uint32_t srid, std::string_view function);

irs::geo::ProjectionSpec ProjectionOfInput(const BindScalarFunctionInput& input,
                                           std::string_view function);

void Reproject(const irs::geo::Reprojection& reprojection,
               const irs::geo::Vertices& vertices, irs::geo::Columns& into,
               std::string_view function);

}  // namespace duckdb
