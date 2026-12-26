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

#include <optional>
#include <span>
#include <string_view>

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class FileColumns final {
 public:
  FileColumns(std::span<const MultiFileColumnDefinition> of_file,
              std::span<const MultiFileColumnDefinition> of_scan);

  MultiFileLocalIndex Find(const MultiFileColumnDefinition& of_scan) const;

 private:
  using Positions =
    irs::containers::FlatHashMap<std::string_view, MultiFileLocalIndex>;

  Positions OtherSpellings() const;

  std::span<const MultiFileColumnDefinition> _of_file;
  std::span<const MultiFileColumnDefinition> _of_scan;
  Positions _positions;
  mutable std::optional<Positions> _others;
};

}  // namespace duckdb
