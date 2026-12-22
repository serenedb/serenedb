////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include "iresearch/utils/constants.hpp"
#include "server/function/macro_function.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include <string>
#include <string_view>

namespace sdb::pg {

bool RequiresQuotes(std::string_view ident);

std::string QuoteIdentifier(std::string_view ident);
std::string QuoteLiteral(std::string_view value);

int32_t ParseInt4(std::string_view text);

std::string MacroBody(const duckdb::MacroFunction& macro);

std::string_view MacroParameterName(const duckdb::MacroFunction& macro,
                                    duckdb::idx_t index);

}  // namespace sdb::pg
