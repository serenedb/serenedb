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
#include <memory>

#include "server/catalog/oid.hpp"
#include "server/catalog/search_path.hpp"

namespace sdb::catalog {

struct SessionObjects;

struct Login {
  Oid role = 0;
  Oid database = 0;
  SearchPathPtr path;
  int32_t process = 0;
  bool client = false;
  std::shared_ptr<SessionObjects> objects;
};

struct CurrentPlace {
  bool operator==(const CurrentPlace&) const = default;

  Oid place = 0;
  SearchPathPtr path;
};

}  // namespace sdb::catalog
