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
#include <iresearch/common/text_form.hpp>
#include <iresearch/function/cast/cast_function_set.hpp>
#include <iresearch/utils/pg/sql_error.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string_view>

namespace sdb::pg {

enum class ByteaOutput : uint8_t {
  Hex,
  Escape,
};

irs::pg::SqlErrorData ByteaInputError(std::string_view input,
                                      const duckdb::TextParsed& parsed);

void RegisterBytea(duckdb::CastFunctionSet& casts);

}  // namespace sdb::pg
namespace magic_enum {

template<>
[[maybe_unused]] constexpr customize::customize_t
customize::enum_name<sdb::pg::ByteaOutput>(
  sdb::pg::ByteaOutput value) noexcept {
  switch (value) {
    case sdb::pg::ByteaOutput::Hex:
      return "hex";
    case sdb::pg::ByteaOutput::Escape:
      return "escape";
  }
  return default_tag;
}

}  // namespace magic_enum
