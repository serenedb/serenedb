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

#include <iresearch/common/types/vector.hpp>
#include <string_view>

namespace irs::geo {

void OrdinatesOfPoints(const duckdb::Vector& rows, size_t axis,
                       duckdb::idx_t count, duckdb::Vector& result,
                       std::string_view function);

void OrdinatesOrNull(const duckdb::Vector& rows, size_t axis,
                     duckdb::idx_t count, duckdb::Vector& result);

void BoundsOfRows(const duckdb::Vector& rows, size_t axis, bool max,
                  duckdb::idx_t count, duckdb::Vector& result);

void VertexCounts(const duckdb::Vector& rows, duckdb::idx_t count,
                  duckdb::Vector& result);

}  // namespace irs::geo
