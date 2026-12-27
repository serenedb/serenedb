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

#include <memory>
#include <span>
#include <string>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/catalog/view.hpp"

namespace sdb::catalog {

struct Dropped {
  const Object* object = nullptr;
  Oid part = 0;
  bool default_only = false;
};

void Drop(Change& change, std::span<const Dropped> targets, bool cascade);
void DropReplaced(Change& change, const Object& replaced,
                  std::span<const Dropped> targets);

std::shared_ptr<const PropertyGraphDefinition> WithoutGone(
  const CatalogView& view, const Object& graph);

bool Uses(const CatalogView& view, const duckdb::LogicalType& type, Oid object);

}  // namespace sdb::catalog
