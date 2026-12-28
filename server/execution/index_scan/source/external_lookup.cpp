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

#include "server/execution/index_scan/source/external_lookup.hpp"

#include <absl/cleanup/cleanup.h>

#include <ranges>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {

ExternalLookupIndexSource::ExternalLookupIndexSource(
  duckdb::ClientContext& context, ViewFastPath fast_path,
  const LookupColumns& columns)
  : ViewIndexSourceBase{std::move(fast_path)} {
  const auto& remote = *_fast_path.remote;
  _columns.reserve(columns.projected.size());
  InitProjection(context, columns,
                 remote.columns |
                   std::views::transform(&catalog::RemoteColumn::name) |
                   std::ranges::to<std::vector<std::string_view>>(),
                 [&](duckdb::idx_t source_col) {
                   SDB_ASSERT(source_col < remote.columns.size());
                   _columns.push_back(static_cast<uint32_t>(source_col));
                   return remote.columns[source_col].type;
                 });
  std::vector<duckdb::LogicalType> types;
  types.reserve(_columns.size() + 1);
  types.push_back(duckdb::LogicalType::BIGINT);
  types.insert(types.end(), _scratch_types.begin(), _scratch_types.end());
  _fetched.Initialize(context, types);
  _key.reserve(_fast_path.key_columns.size());
  for (const auto& column : _fast_path.key_columns) {
    _key.push_back(column.source_index);
  }
}

// Request column k is key column k. A row id is one value, so the vector itself
// is the only key column; any other key spreads its children across a column
// each. The columns reference the pk's buffers, so nothing is copied.
void ExternalLookupIndexSource::BorrowKeyColumns(duckdb::Vector& pk,
                                                 duckdb::idx_t count) {
  const std::span<duckdb::Vector> sources =
    _fast_path.pk_spec == PkSpec::ExternalRowId
      ? std::span{&pk, 1}
      : std::span{duckdb::StructVector::GetEntries(pk)};
  // Refilled, not rebuilt: clear() keeps the column vector's capacity, so only
  // the first batch allocates.
  _key_chunk.data.clear();
  irs::containers::ReserveMore(_key_chunk.data, sources.size());
  for (const auto& source : sources) {
    _key_chunk.data.emplace_back(duckdb::Vector::Ref(source));
  }
  _key_chunk.SetChildCardinality(count);
}

duckdb::idx_t ExternalLookupIndexSource::Materialize(
  duckdb::ClientContext& context, duckdb::Vector& pk, duckdb::idx_t count,
  duckdb::DataChunk& output) {
  if (count == 0) {
    return 0;
  }
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);

  AliasOutput(output);
  BorrowKeyColumns(pk, count);
  _survivor_idx.resize(count);

  const auto& server =
    ConnectionContext::Get(context).View().Get(_fast_path.server);
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  auto call = catalog::CallOf(context, server);
  absl::Cleanup failed = [&] {
    catalog::ForgetRemote(context, *session.State().source, *_fast_path.remote);
  };
  const auto rows =
    session.Fetch(call, *_fast_path.remote, _key, _key_chunk, _columns);
  duckdb::idx_t found = 0;
  for (_fetched.Reset(); rows->Next(_fetched); _fetched.Reset()) {
    const auto batch = _fetched.size();
    SDB_ASSERT(found + batch <= count);
    const auto positions = _fetched.data[0].Values<int64_t>();
    for (duckdb::idx_t r = 0; r < batch; ++r) {
      _survivor_idx[found + r] =
        static_cast<duckdb::idx_t>(positions.GetValueUnsafe(r));
    }
    for (duckdb::idx_t c = 0; c < _columns.size(); ++c) {
      duckdb::VectorOperations::Copy(_fetched.data[c + 1], _tf_target.data[c],
                                     batch, 0, found);
    }
    found += batch;
  }
  std::move(failed).Cancel();
  _tf_target.SetChildCardinality(found);

  RunCastPass(output, found);
  GatherNonLookupColumns(output, found);
  return found;
}

}  // namespace sdb::connector
