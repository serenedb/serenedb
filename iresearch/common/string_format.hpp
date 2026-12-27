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

#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/uhugeint.hpp"

namespace duckdb {

enum class FormatArgumentType : uint8_t {
  BOOLEAN,
  BIGINT,
  UBIGINT,
  HUGEINT,
  UHUGEINT,
  DOUBLE,
  STRING,
};

struct FormatArgument {
  explicit FormatArgument(bool value)
    : type(FormatArgumentType::BOOLEAN), boolean(value) {}
  explicit FormatArgument(int64_t value)
    : type(FormatArgumentType::BIGINT), bigint(value) {}
  explicit FormatArgument(uint64_t value)
    : type(FormatArgumentType::UBIGINT), ubigint(value) {}
  explicit FormatArgument(hugeint_t value)
    : type(FormatArgumentType::HUGEINT), hugeint(value) {}
  explicit FormatArgument(uhugeint_t value)
    : type(FormatArgumentType::UHUGEINT), uhugeint(value) {}
  explicit FormatArgument(double value)
    : type(FormatArgumentType::DOUBLE), floating(value) {}
  explicit FormatArgument(std::string_view value)
    : type(FormatArgumentType::STRING), boolean(false), string(value) {}

  FormatArgumentType type;
  union {
    bool boolean;
    int64_t bigint;
    uint64_t ubigint;
    hugeint_t hugeint;
    uhugeint_t uhugeint;
    double floating;
  };
  std::string_view string;
};

class StringFormat {
 public:
  static std::string Printf(std::string_view format,
                            const std::vector<FormatArgument>& args);
  static std::string Format(std::string_view format,
                            const std::vector<FormatArgument>& args);
  static void Printf(std::string& result, std::string_view format,
                     const std::vector<FormatArgument>& args);
  static void Format(std::string& result, std::string_view format,
                     const std::vector<FormatArgument>& args);
};

}  // namespace duckdb
