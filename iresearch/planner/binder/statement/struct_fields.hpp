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
#include <optional>
#include <span>
#include <variant>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct AddedField {
  Value value;
};
struct DroppedField {};
struct RenamedField {
  Identifier name;
};

using FieldAction = std::variant<AddedField, DroppedField, RenamedField>;

struct ChangedStruct {
  std::unique_ptr<ParsedExpression> Convert(
    std::unique_ptr<ParsedExpression> value) const;

  LogicalType type;
  Value mapping;
  std::unique_ptr<ParsedExpression> added;
};

std::optional<ChangedStruct> ChangeField(const LogicalType& type,
                                         std::span<const Identifier> path,
                                         const FieldAction& action,
                                         bool tolerate);

}  // namespace duckdb
