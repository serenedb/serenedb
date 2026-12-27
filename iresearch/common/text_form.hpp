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

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

struct TextForm {
  struct Postgres {};
  struct DuckDB {};
  struct DuckDBStrict {};
  struct Json {};
};

enum class TextFailure : uint8_t {
  NONE,
  SYNTAX,
  RANGE,
  MONTH,
  OFFSET,
  HEX_DIGIT,
  ODD_DIGITS,
  ESCAPE,
  UNTERMINATED,
  NON_ASCII,
};

struct TextParsed {
  TextFailure failure;
  idx_t position;

  bool Ok() const { return failure == TextFailure::NONE; }
  bool OutOfRange() const {
    return failure == TextFailure::RANGE || failure == TextFailure::MONTH;
  }
};

}  // namespace duckdb
