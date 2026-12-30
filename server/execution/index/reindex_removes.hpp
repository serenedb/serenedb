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

#include <compare>
#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/store_version.hpp"

namespace sdb::connector {

struct FileRow {
  auto operator<=>(const FileRow&) const = default;

  uint64_t file = 0;
  int64_t row = 0;
};

irs::DocRemovalBuilder ResolveRemoves(
  const search::StoreVersion& snapshot,
  irs::TrackedVector<uint64_t> deleted_files,
  irs::TrackedVector<IcebergObserve::DeleteMask> masks,
  irs::TrackedVector<FileRow> rows);

}  // namespace sdb::connector
