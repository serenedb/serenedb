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
#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/main/client_context.hpp>
#include <string>

namespace sdb::pg {

std::string DescribeObject(duckdb::ClientContext& context,
                           const duckdb::CatalogEntry& entry,
                           int32_t column = 0);

std::string DescribeObject(duckdb::ClientContext& context, uint64_t classid,
                           uint64_t objid, int32_t objsubid);

}  // namespace sdb::pg
