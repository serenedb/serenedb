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

#include <cstddef>
#include <cstdint>
#include <vector>

#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/version.hpp"

namespace sdb::catalog {

struct Broken {
  enum class How : uint8_t {
    Gone,
    Type,
    Macro,
    IndexedResult,
    Result,
    ParameterName,
    ParameterDefault,
  };

  Oid referenced = 0;
  How how = How::Gone;
  size_t parameter = 0;
};

std::vector<Broken> BrokenBy(const Object& before, const Object& after);
bool Breaks(const Broken& broken, Kind user) noexcept;

constexpr bool IsExpanded(Kind kind) noexcept {
  return kind == Kind::View || kind == Kind::Function ||
         kind == Kind::PropertyGraph;
}

bool LeadsToItself(const CatalogVersion& version, const Object& from);
const Object* GraphLeadingToItself(const CatalogVersion& version,
                                   const Object& from);
[[noreturn]] void ThrowLeadsToItself(const Object& relation);

}  // namespace sdb::catalog
