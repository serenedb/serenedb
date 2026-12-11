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

#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <iresearch/utils/containers/tracked_strings.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/string.hpp>
#include <string_view>

#include "test_alloc.hpp"

namespace tests {

inline std::string_view StringOf(std::string_view value) { return value; }

inline std::string_view StringOf(irs::bytes_view value) {
  return irs::ViewCast<char>(value);
}

template<typename Range>
irs::containers::TrackedStrings StringsOf(const Range& values) {
  irs::containers::TrackedStrings strings{TestAccount()};
  for (const auto& value : values) {
    strings.push_back(StringOf(value));
  }
  return strings;
}

template<typename... Values>
irs::containers::TrackedStrings Strings(const Values&... values) {
  irs::containers::TrackedStrings strings{TestAccount()};
  strings.reserve(sizeof...(values));
  (strings.push_back(StringOf(values)), ...);
  return strings;
}

inline duckdb::DatabaseInstance& Database() {
  return irs::DuckDBEngine::Instance().instance();
}

inline duckdb::SharedObjectCache& Cache() {
  return Database().GetSharedObjectCache();
}

inline irs::analysis::MakeContext MakeCtx(
  duckdb::LogicalTypeId input = duckdb::LogicalTypeId::VARCHAR) {
  return {.input = input, .cache = Cache(), .alloc = TestAccount()};
}

duckdb::ClientContext& EngineContext();

void CloseEngineContext();

duckdb::DuckDB NewInstance(duckdb::DBConfig& config);

duckdb::DuckDB NewInstance();

}  // namespace tests
