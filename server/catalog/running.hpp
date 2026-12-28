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

#include <memory>
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/log/record.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/version.hpp"

namespace sdb::catalog {

bool HasStore(const CatalogVersion& version, const Object& object);
Oid TablespaceOf(absl::FunctionRef<const Object&(Oid)> find,
                 const Object& relation);
std::string StorePathOf(const CatalogVersion& version, const Object& relation);

std::shared_ptr<Running> MakeRunning(duckdb::ClientContext& context,
                                     const CatalogVersion& version,
                                     const Object& object);
std::shared_ptr<Running> RestoreRunning(const CatalogVersion& version,
                                        const Object& object,
                                        LogContents& contents);

}  // namespace sdb::catalog
