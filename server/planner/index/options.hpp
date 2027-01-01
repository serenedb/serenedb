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

#include <string_view>

#include "iresearch/index/column_info.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/geo/geo_options.hpp"
#include "server/catalog/definition.hpp"

namespace sdb::connector {

constexpr bool IsVectorMethod(std::string_view method) noexcept {
  return method == catalog::kIvfKeyMethod || method == catalog::kHnswKeyMethod;
}

irs::ColumnOptions ReadVectorOptions(duckdb::ClientContext& context,
                                     std::string_view method,
                                     std::string_view column,
                                     const duckdb::LogicalType& type,
                                     const catalog::Options& options);

void RequireShapes(std::string_view column, const duckdb::LogicalType& type);

irs::geo::GeoOptions ReadGeoOptions(std::string_view column,
                                    const duckdb::LogicalType& type,
                                    const catalog::Options& options);

void ReadIncludedOptions(duckdb::ClientContext& context, std::string_view name,
                         const duckdb::LogicalType& type,
                         const catalog::Options& options,
                         catalog::IncludedColumn& included);

}  // namespace sdb::connector
