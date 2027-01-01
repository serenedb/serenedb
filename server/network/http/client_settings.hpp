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

#include "iresearch/io/files/opener.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/network/http/client.hpp"

namespace irs::http {

void ParseProxy(std::string_view value, Proxy& proxy);
void MergeHeaders(const duckdb::Value& headers,
                  std::vector<std::pair<std::string, std::string>>& into);

Options ReadOptions(duckdb::optional_ptr<duckdb::FileOpener> opener);

}  // namespace irs::http
