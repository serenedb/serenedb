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

#include <array>
#include <cstdint>
#include "server/catalog/types/builtin.hpp"
#include <span>
#include <string_view>

#include "server/catalog/system/oids.hpp"

namespace sdb::pg {

struct BuiltinProc {
  int32_t oid;
  std::string_view name;
  int16_t nargs;
  int32_t rettype;
  std::array<int32_t, 3> argtypes;
  char kind;
  bool retset;
  char volatility;
  bool strict;
  int32_t lang;
  std::string_view src;
};

struct BuiltinCollation {
  int32_t oid;
  std::string_view name;
  char provider;
  std::string_view locale;
  bool deterministic = true;
};

std::span<const irs::pg::BuiltinType> BuiltinTypes();
const irs::pg::BuiltinType* FindBuiltinType(int64_t oid);
const irs::pg::BuiltinType* FindBuiltinType(duckdb::idx_t nsp,
                                            std::string_view name);
const irs::pg::BuiltinType* FindBuiltinRowType(duckdb::idx_t relid);

std::span<const BuiltinProc> BuiltinProcs();

std::span<const BuiltinCollation> BuiltinCollations();
const BuiltinCollation* FindBuiltinCollation(int64_t oid);
int32_t CollationOid(std::string_view collation);

}  // namespace sdb::pg
