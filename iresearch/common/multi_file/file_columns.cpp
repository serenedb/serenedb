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

#include "iresearch/common/multi_file/file_columns.hpp"

#include <absl/algorithm/container.h>

#include <vector>

#include "iresearch/common/name_lookup.hpp"

namespace duckdb {
namespace {

std::string_view NameInFile(const MultiFileColumnDefinition& of_scan) {
  const auto& given = of_scan.identifier;
  return given.IsNull() || given.type().id() != LogicalTypeId::VARCHAR
           ? std::string_view{of_scan.name}
           : std::string_view{StringValue::Get(given)};
}

}  // namespace

FileColumns::FileColumns(std::span<const MultiFileColumnDefinition> of_file,
                         std::span<const MultiFileColumnDefinition> of_scan)
  : _of_file{of_file}, _of_scan{of_scan} {
  _positions.reserve(of_file.size());
  for (size_t i = 0; i < of_file.size(); ++i) {
    _positions.try_emplace(of_file[i].name, i);
  }
}

FileColumns::Positions FileColumns::OtherSpellings() const {
  Positions others;
  const auto is_lower = [](std::string_view name) { return !HasCapital(name); };
  if (absl::c_all_of(_of_file,
                     [&](const auto& column) { return is_lower(column.name); }) &&
      absl::c_all_of(_of_scan, [&](const auto& column) {
        return is_lower(NameInFile(column));
      })) {
    return others;
  }
  std::vector<std::string_view> of_file;
  of_file.reserve(_of_file.size());
  for (const auto& column : _of_file) {
    of_file.push_back(column.name);
  }
  NameIndex of_scan;
  of_scan.Reserve(_of_scan.size());
  for (size_t i = 0; i < _of_scan.size(); ++i) {
    of_scan.Add(Identifier{NameInFile(_of_scan[i])}, i);
  }
  const auto matches = of_scan.Match(of_file);
  for (size_t i = 0; i < matches.size(); ++i) {
    if (matches[i]) {
      others.try_emplace(NameInFile(_of_scan[matches[i].position]), i);
    }
  }
  return others;
}

MultiFileLocalIndex FileColumns::Find(
  const MultiFileColumnDefinition& of_scan) const {
  const auto name = NameInFile(of_scan);
  const auto find_in = [&](const Positions& positions) {
    const auto known = positions.find(name);
    return known == positions.end() ? MultiFileLocalIndex{} : known->second;
  };
  const auto known = find_in(_positions);
  if (known.IsValid()) {
    return known;
  }
  if (!_others) {
    _others = OtherSpellings();
  }
  return find_in(*_others);
}

}  // namespace duckdb
