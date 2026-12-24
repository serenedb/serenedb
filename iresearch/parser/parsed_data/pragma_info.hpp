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

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct PragmaInfo {
  std::unique_ptr<PragmaInfo> Copy() const;
  std::string ToString() const;

  Identifier name;
  std::vector<std::unique_ptr<ParsedExpression>> parameters;
  case_insensitive_map_t<std::unique_ptr<ParsedExpression>> named_parameters;
};

}  // namespace duckdb
