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
#include <string>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/constraint_check_mode.hpp"
#include "server/storage/index_form.hpp"

namespace sdb::search {

enum class KeyKind : uint8_t {
  Unique,
  Reference,
};

struct KeySpec {
  KeyKind kind = KeyKind::Unique;
  bool validated = true;
  duckdb::ConstraintCheckMode check_mode = duckdb::ConstraintCheckMode::DEFAULT;
  catalog::Oid oid = 0;
  catalog::Oid referenced_table = 0;
  irs::field_id referenced_field = 0;
  ConstraintKey key;
  std::vector<duckdb::LogicalType> types;
  std::string constraint;
  std::vector<std::string> names;
};

}  // namespace sdb::search
