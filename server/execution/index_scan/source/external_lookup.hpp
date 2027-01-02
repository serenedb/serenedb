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
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/index_scan/source/view.hpp"
#include "server/planner/index/view_fast_path.hpp"

namespace sdb::connector {

class ExternalLookupIndexSource final : public ViewIndexSourceBase {
 public:
  ExternalLookupIndexSource(duckdb::ClientContext& context,
                            ViewFastPath fast_path,
                            const LookupColumns& columns);

  duckdb::idx_t Materialize(duckdb::ClientContext& context, duckdb::Vector& pk,
                            duckdb::idx_t count,
                            duckdb::DataChunk& output) final;

 private:
  void BorrowKeyColumns(duckdb::Vector& pk, duckdb::idx_t count);

  irs::TrackedVector<uint32_t> _key;
  irs::TrackedVector<uint32_t> _columns;
  //! Key columns referencing the current batch's pk; refilled per batch.
  duckdb::DataChunk _key_chunk;
  duckdb::DataChunk _fetched;
};

}  // namespace sdb::connector
