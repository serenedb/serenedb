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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/remote/source.hpp"

namespace sdb::catalog {

std::unique_ptr<duckdb::KeyValueSecret> CreateSourceSecret(
  duckdb::ClientContext& context, duckdb::CreateSecretInput& input);
void AddSource(duckdb::BuiltinFunctions& loader, SourceKind kind);
void RegisterSources(duckdb::BuiltinFunctions& loader);
void RegisterSourceLogs(duckdb::LogManager& logs);

}  // namespace sdb::catalog
