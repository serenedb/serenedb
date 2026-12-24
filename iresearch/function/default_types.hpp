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
#include <span>
#include <string_view>

#include "catalog/builtin.h"
#include "catalog/oid.h"
#include "iresearch/common/types.hpp"

namespace duckdb {

class BuiltinFunctions;

struct DefaultType {
  std::string_view name;
  sdb::catalog::Oid oid = 0;
  sdb::catalog::Oid schema = 0;
  std::shared_ptr<const sdb::catalog::BuiltinTypeDefinition> definition;
};

std::span<const DefaultType> DefaultTypes();
const DefaultType* FindDefaultType(std::string_view name);

LogicalType DefaultNumericType();

void RegisterDefaultTypes(BuiltinFunctions& builtins);

}  // namespace duckdb
