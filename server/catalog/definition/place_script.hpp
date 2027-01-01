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

#include <absl/functional/function_ref.h>

#include <string>
#include <vector>

#include "server/catalog/definition/print.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/view.hpp"

namespace sdb::catalog {

struct PlaceScript {
  std::string head;
  std::string before_rows;
  std::vector<const Object*> tables;
  std::string after_rows;
};

std::vector<const Object*> InOrderOfUse(const CatalogView& view,
                                        std::vector<const Object*> objects);

PlaceScript ScriptOf(const Printer& printer, const SearchPath& path, Oid place,
                     absl::FunctionRef<bool(const Object&)> wanted);

}  // namespace sdb::catalog
