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

#include "server/catalog/catalog.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/session/client_context.hpp"

#include "server/catalog/store/log.hpp"
#include "server/storage/store_commit.hpp"
#include "server/storage/store_replay.hpp"

namespace sdb::search {

inline constexpr uint32_t kLogFrameBytes = uint32_t{256} << 10;

void PackRows(LoggedRows& rows, uint32_t frame_bytes, irs::Parallel parallel);
void PackPatches(std::span<SegmentPatch> patches, uint32_t frame_bytes,
                 irs::Parallel parallel);
void PackDelta(StoreDelta& delta, uint32_t frame_bytes, irs::Parallel parallel);

void WriteStoreDelta(duckdb::BinarySerializer& object,
                     catalog::RecordBuffer& out, const StoreDelta& delta);

void ReplayStoreDelta(duckdb::ClientContext& context, StoreReplay* replay,
                      duckdb::Catalog* catalog,
                      duckdb::BinaryDeserializer& object,
                      duckdb::MemoryStream& stream,
                      duckdb::StorageVersion version);

}  // namespace sdb::search
