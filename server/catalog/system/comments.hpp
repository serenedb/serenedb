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
#include <span>
#include <string_view>

#include "iresearch/utils/constants.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::pg {

struct BuiltinDescription {
  int32_t classid;
  int32_t objid;
  std::string_view text;
};

std::span<const BuiltinDescription> BuiltinDescriptions();
bool IsListed(const BuiltinDescription& description);
std::string_view FindBuiltinDescription(uint64_t classid, uint64_t objid);

duckdb::idx_t ClassOf(catalog::Kind kind) noexcept;

std::string_view CommentOf(const catalog::Object& object) noexcept;
std::string_view CommentOf(const catalog::Object& object,
                           catalog::Oid part) noexcept;

}  // namespace sdb::pg
