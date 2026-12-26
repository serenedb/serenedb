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

#include <iresearch/function/built_in_functions.hpp>
#include <string_view>

namespace sdb::connector {

void RegisterEsFunctions(duckdb::BuiltinFunctions& loader);

// The inverted index on an ES index's text properties is the relation
// "<index>$text" ('$' cannot appear in a validated index name); _search
// queries with match clauses run against it.
inline constexpr std::string_view kEsTextIndexSuffix = "$text";

}  // namespace sdb::connector
