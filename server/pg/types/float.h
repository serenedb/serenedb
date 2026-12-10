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

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/number_text.hpp>
#include <iresearch/function/cast/cast_function_set.hpp>
#include <iresearch/utils/assert.hpp>
#include <limits>
#include <string_view>
#include <type_traits>

namespace sdb::pg {

inline constexpr size_t kNumberStrMaxLen = duckdb::NumberText::SLACK;

void RegisterFloat(duckdb::CastFunctionSet& casts);

}  // namespace sdb::pg
