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

#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <utility>

namespace irs::pg {

static_assert(absl::c_is_sorted(kBuiltinTypes, kByOid));

static_assert(absl::c_all_of(kBuiltinTypes, [](const BuiltinType& type) {
  return type.type != 'd' || FindBaseType(type.basetype);
}));

const BuiltinType* FindBaseType(duckdb::idx_t nsp, std::string_view name) {
  static const auto kByName = [] {
    irs::containers::FlatHashMap<std::pair<duckdb::idx_t, std::string_view>,
                                 const BuiltinType*>
      index;
    for (const auto& type : kBuiltinTypes) {
      index.emplace(std::pair{type.nsp, type.name}, &type);
    }
    return index;
  }();
  const auto it = kByName.find(std::pair{nsp, name});
  return it == kByName.end() ? nullptr : it->second;
}

}  // namespace irs::pg
