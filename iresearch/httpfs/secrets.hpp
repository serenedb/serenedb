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

#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/main/secret/secret_manager.hpp>
#include <string_view>

namespace irs::httpfs {

inline constexpr int64_t kRefreshMarginMs = 5 * 60 * 1000;

absl::Mutex& SecretRefreshMutex();

bool RefreshSecrets(duckdb::ClientContext& context, std::string_view path,
                    bool expiring_only);

bool Expiring(int64_t expiration_ms);

bool Expiring(const duckdb::KeyValueSecret& secret);

bool RefreshSecret(duckdb::ClientContext& context,
                   const duckdb::SecretEntry& entry);

void RegisterSecrets(duckdb::ExtensionLoader& loader);

}  // namespace irs::httpfs
