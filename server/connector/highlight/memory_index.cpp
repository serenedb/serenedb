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

#include "connector/highlight/memory_index.h"

#include <absl/strings/str_cat.h>

#include <duckdb/main/database.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/utils/duckdb_engine.hpp>

namespace sdb::connector::highlight {

MemoryIndex::MemoryIndex()
  : _fs{irs::DuckDBEngine::Instance().instance()},
    _directory{std::make_shared<const irs::SegmentDirectory>(
      irs::DuckDBEngine::Instance().instance(), _fs,
      absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "highlight"), nullptr,
      std::make_shared<irs::HnswBases>(), /*pack=*/true)} {}

}  // namespace sdb::connector::highlight
