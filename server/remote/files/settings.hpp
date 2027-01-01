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

#include <span>
#include <string_view>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/network/http/client.hpp"
#include "server/session/settings/settings.hpp"

namespace irs::httpfs {

inline constexpr uint64_t kListConcurrency = 256;
inline constexpr uint64_t kPartsInFlight = 20;

http::Options HttpOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                          std::string_view path,
                          std::span<const char* const> secret_types);

template<typename S>
S::RETURN_TYPE Setting(duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const auto context = duckdb::FileOpener::TryGetClientContext(opener);
  return context ? duckdb::Settings::Get<S>(*context)
                 : duckdb::Settings::Get<S>(Runtime::Get().Config());
}

bool OpensAnyFile(duckdb::optional_ptr<duckdb::FileOpener> opener);

void ApplyEnvironment(duckdb::RuntimeConfig& config);

}  // namespace irs::httpfs
