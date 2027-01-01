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
#include <limits>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::connector {

struct RelationColumn {
  static constexpr uint32_t kNotInRow = std::numeric_limits<uint32_t>::max();

  std::string_view name;
  const duckdb::LogicalType* type = nullptr;
  catalog::Oid oid = 0;
  uint32_t storage = 0;
  uint32_t in_row = kNotInRow;
  catalog::Column::Identity identity = catalog::Column::Identity::None;
  bool generated = false;
  bool not_null = false;
};

}  // namespace sdb::connector
