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
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function.hpp>
#include <iresearch/function/table_function.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/source.h"

namespace sdb::catalog {

struct RemoteScanData final : duckdb::FunctionData {
  std::unique_ptr<duckdb::FunctionData> Copy() const final;
  bool Equals(const duckdb::FunctionData& other) const final;

  const Object* server = nullptr;
  ObjectPtr unnamed;
  std::shared_ptr<const RemoteObject> object;
  std::optional<RemoteQuery> query;
  std::vector<RemoteOrder> order;
  std::optional<uint64_t> limit;
  uint64_t offset = 0;
  bool filters = false;
};

bool IsRemoteScan(const duckdb::BaseTableFunction& function) noexcept;
duckdb::TableFunction RemoteScanFunction(const SourceKind& kind);
void RegisterRemoteFunctions(duckdb::BuiltinFunctions& loader,
                             const SourceKind& kind);

}  // namespace sdb::catalog
