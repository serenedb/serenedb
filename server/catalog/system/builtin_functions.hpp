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
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/system/builtin.hpp"

namespace sdb::pg {

struct BuiltinFunction {
  duckdb::idx_t oid = 0;
  std::string_view name;
  duckdb::idx_t nsp = 0;
  char kind = 'f';
  duckdb::idx_t lang = 0;
  duckdb::idx_t rettype = 0;
  std::vector<duckdb::idx_t> argtypes;
  duckdb::idx_t variadic = 0;
  bool retset = false;
  bool strict = false;
  char volatility = 'i';
  std::string_view src;
  duckdb::RoleCapability capability = duckdb::RoleCapability::None;
  const catalog::Object* object = nullptr;
};

class BuiltinFunctions final {
 public:
  static const BuiltinFunctions& Get();

  BuiltinFunctions();

  std::span<const BuiltinFunction> All() const noexcept { return _functions; }
  const BuiltinFunction* Find(duckdb::idx_t oid) const {
    return irs::pg::FindByOid(_functions, oid);
  }
  std::span<const uint32_t> Named(std::string_view name) const {
    const auto it = _by_name.find(name);
    return it == _by_name.end() ? std::span<const uint32_t>{} : it->second;
  }

 private:
  std::vector<BuiltinFunction> _functions;
  irs::containers::FlatHashMap<std::string_view, std::vector<uint32_t>>
    _by_name;
};

std::optional<std::span<const catalog::Grant>> GrantsOf(
  const BuiltinFunction& function);

}  // namespace sdb::pg
