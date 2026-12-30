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

#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"

namespace duckdb {

class Vector;

enum class Utf8Validation : uint8_t {
  STRICT_UTF8 = 1,
  REPLACE_UTF8 = 2,
  IGNORE_UTF8 = 3,
};

Utf8Validation ParseUtf8Validation(const std::string& value);

const ByteSet& NonAsciiBytes();

template<typename VISIT>
void ForEachNonAscii(std::string_view data, VISIT&& visit) {
  ForEachSpecial(data, NonAsciiBytes(), std::forward<VISIT>(visit));
}

std::string_view Utf8Replacement(Utf8Validation mode);

template<typename Out>
void RepairUtf8(const char* data, idx_t size, std::string_view replacement,
                Out& out) {
  out.reserve(out.size() + size);
  irs::utf8_utils::ForEachValidRun(
    data, size, [&](const char* run, idx_t length) { out.append(run, length); },
    [&] { out.append(replacement.data(), replacement.size()); });
}

string_t RepairUtf8(Utf8Validation mode, Vector& result, const char* data,
                    idx_t size);

enum class Utf8Checked : uint8_t {
  VALID,
  REPAIRED,
  INVALID,
};

Utf8Checked RepairInvalidUtf8(Utf8Validation mode, Vector* result,
                              const char* data, idx_t size, string_t& repaired);

inline Utf8Checked ValidateOrRepairUtf8(Utf8Validation mode, Vector* result,
                                        const char* data, idx_t size,
                                        string_t& repaired) {
  if (irs::utf8_utils::IsValid(data, size)) {
    return Utf8Checked::VALID;
  }
  return RepairInvalidUtf8(mode, result, data, size, repaired);
}

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<duckdb::Utf8Validation>(
  duckdb::Utf8Validation value) noexcept {
  switch (value) {
    case duckdb::Utf8Validation::STRICT_UTF8:
      return "STRICT";
    case duckdb::Utf8Validation::REPLACE_UTF8:
      return "REPLACE";
    case duckdb::Utf8Validation::IGNORE_UTF8:
      return "IGNORE";
  }
  return default_tag;
}

}  // namespace magic_enum
