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
#include <optional>
#include <string>

#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

struct SequenceOptions {
  std::string ToString() const;

  std::optional<LogicalType> type;
  std::optional<int64_t> start;
  std::optional<int64_t> increment;
  std::optional<int64_t> min;
  std::optional<int64_t> max;
  std::optional<int64_t> cache;
  std::optional<bool> cycle;
  std::optional<QualifiedColumnName> owned_by;
  bool no_min = false;
  bool no_max = false;
};

struct CreateSequenceInfo final
  : CreateInfoOf<CreateSequenceInfo, sdb::catalog::Kind::Sequence> {
  std::string ToString() const final;

  SequenceOptions options;
};

}  // namespace duckdb
