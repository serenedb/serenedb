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

#include "iresearch/utils/error/error_manager.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/icu/utf8_utils.hpp"

namespace duckdb {

InvalidInputException ErrorManager::InvalidUnicodeError(
  std::string_view input, std::string_view context) {
  using enum irs::utf8_utils::UnicodeInvalidReason;
  auto reason = InvalidUnicode;
  irs::utf8_utils::Analyze(input.data(), input.size(), &reason);
  return InvalidInputException(
    absl::StrCat("Invalid unicode",
                 reason == ByteMismatch ? " (byte sequence mismatch)" : "",
                 " detected in ", context));
}

}  // namespace duckdb
