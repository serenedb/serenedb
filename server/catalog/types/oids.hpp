////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <string_view>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "server/catalog/static_strings.hpp"

namespace irs::pg {

inline constexpr uint64_t kInvalidOid = 0;

constexpr uint32_t WireOid(uint64_t oid) { return static_cast<uint32_t>(oid); }

inline constexpr duckdb::idx_t kMinFork = 8000;
inline constexpr duckdb::idx_t kMinSystem = 16384;
inline constexpr duckdb::idx_t kMaxSystem = 262144;

#include "server/catalog/types/generated/type_catalog_oids.gen.inc"

struct SystemObject {
  duckdb::idx_t oid;
  std::string_view name;
};

inline constexpr std::array kSystemNamespaces{
  SystemObject{kPgCatalogSchema, irs::StaticStrings::kPgCatalogSchema},
  SystemObject{kPgInformationSchema, irs::StaticStrings::kInformationSchema},
};

template<typename T, size_t N>
constexpr const T* FindSystemObject(const std::array<T, N>& objects,
                                    duckdb::idx_t oid) {
  return irs::FindIf(objects,
                     [&](const auto& object) { return object.oid == oid; });
}

template<typename T, size_t N>
constexpr const T* FindSystemObject(const std::array<T, N>& objects,
                                    std::string_view name) {
  return irs::FindIf(objects,
                     [&](const auto& object) { return object.name == name; });
}

}  // namespace irs::pg
