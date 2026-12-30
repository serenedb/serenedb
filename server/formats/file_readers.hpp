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

#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "server/parser/tableref/table_function.hpp"

namespace duckdb {

class ClientContext;

inline constexpr std::string_view kMarkdownExtensions[] = {"md", "markdown"};

bool HasExtension(std::string_view path,
                  std::span<const std::string_view> extensions);

std::string_view ReaderName(ClientContext& context, const std::string& path);

std::unique_ptr<TableFunctionRef> ReaderOf(ClientContext& context,
                                           const std::string& path);

}  // namespace duckdb
