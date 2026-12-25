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
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/shared_object_cache.hpp>

namespace tests {

inline duckdb::DatabaseInstance& Database() { return irs::Runtime::Get().Db(); }

inline duckdb::SharedObjectCache& Cache() {
  return Database().GetSharedObjectCache();
}

inline irs::analysis::MakeContext MakeCtx(
  duckdb::LogicalTypeId input = duckdb::LogicalTypeId::VARCHAR) {
  return {.input = input, .cache = Cache()};
}

duckdb::ClientContext& EngineContext();

void CloseEngineContext();

duckdb::DuckDB NewInstance(duckdb::DBConfig& config);

duckdb::DuckDB NewInstance();

void EvictFor(uint64_t bytes,
              const duckdb::GlobalObjectCache::Handle& requester = {});

void EvictEverything();

}  // namespace tests
