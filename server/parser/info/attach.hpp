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

#include "iresearch/types/name/identifier.hpp"
#include "server/catalog/on_create_conflict.hpp"
#include "server/parser/info/create.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct AttachInfo {
  std::string ToString() const;

  Identifier name;
  std::shared_ptr<const ParsedExpression> path;
  ParsedOptions options;
  OnCreateConflict on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
};

struct DetachInfo {
  std::string ToString() const;

  Identifier name;
  bool if_exists = false;
};

}  // namespace duckdb
