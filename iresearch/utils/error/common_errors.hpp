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

namespace irs {

[[noreturn]] void ThrowDivisionByZero();
[[noreturn]] void ThrowOverflow();
[[noreturn]] void ThrowUnderflow();
[[noreturn]] void ThrowBigintOutOfRange();
[[noreturn]] void ThrowNumericOverflow();

[[noreturn]] void ThrowDateOutOfRange();
[[noreturn]] void ThrowDatetimeOutOfRange();
[[noreturn]] void ThrowTimestampOutOfRange();
[[noreturn]] void ThrowIntervalOutOfRange();
[[noreturn]] void ThrowInfiniteTime(std::string_view type);

[[noreturn]] void ThrowOutOfMemory(std::string_view what);
[[noreturn]] void ThrowNoColumn(std::string_view column,
                                std::string_view relation,
                                std::string_view hint = {});
[[noreturn]] void ThrowNullArgument(std::string_view name);
[[noreturn]] void ThrowRedundantOptions();
[[noreturn]] void ThrowInvalidSetting(std::string_view name,
                                      std::string_view value,
                                      std::string_view hint = {},
                                      std::string_view detail = {});

}  // namespace irs
