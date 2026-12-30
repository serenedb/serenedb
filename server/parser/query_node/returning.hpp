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
#include <string>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct ReturningNames {
  bool operator==(const ReturningNames& other) const = default;

  void Serialize(Serializer& serializer) const;
  static ReturningNames Deserialize(Deserializer& deserializer);

  Identifier old_row;
  Identifier new_row;
};

struct ReturningClause {
  static std::string ToString(
    const ReturningNames& names,
    const std::vector<std::unique_ptr<ParsedExpression>>& list);

  ReturningNames names;
  std::vector<std::unique_ptr<ParsedExpression>> list;
};

}  // namespace duckdb
