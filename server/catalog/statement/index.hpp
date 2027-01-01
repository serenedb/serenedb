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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/value.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/statement/change.hpp"

namespace sdb::catalog {

struct IndexSettings {
  Options options;
  uint32_t refresh_ms = 0;
};

IndexSettings NewIndexSettings(duckdb::ClientContext& context,
                               const Options& given, bool of_view);
void SetIndexOption(duckdb::ClientContext& context, Options& options,
                    std::string_view name, const duckdb::Value& value,
                    bool of_view);
void ResetIndexOption(duckdb::ClientContext& context, Options& options,
                      std::string_view name, bool of_view);

uint32_t RefreshInterval(duckdb::ClientContext& context,
                         const duckdb::Value* given, bool of_view);
Object MakeRefreshJob(const Change& change, const Object& index,
                      uint32_t milliseconds);
void SetRefreshInterval(Change& change, const Object& index,
                        uint32_t milliseconds);

}  // namespace sdb::catalog
