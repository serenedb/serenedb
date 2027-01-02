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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <cstddef>
#include <cstdint>
#include <deque>
#include <vector>

#include "iresearch/formats/column/codecs/related_parts.hpp"
#include "iresearch/formats/column/write_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

struct PartPlace {
  codecs::Kind kind;
  uint64_t offset = 0;
  uint64_t size = 0;
  uint64_t front_size = 0;
  encoding::ValueList list;
  uint64_t source_offset = 0;
  uint64_t source_size = 0;
};

enum class PartOrder : uint8_t {
  ByRowGroup,
  ByColumn,
};

class RowGroupParts {
 public:
  RowGroupParts(WriteContext& ctx, PartOrder order) noexcept
    : _ctx{ctx}, _order{order} {}

  RowGroupParts(const RowGroupParts&) = delete;
  RowGroupParts& operator=(const RowGroupParts&) = delete;

  const PartPlace& Add(uint64_t row_group, uint64_t column,
                       codecs::EncodedPart part);

  void Deliver(uint64_t row_group, size_t columns);

  void Finish();

 private:
  struct Waiting {
    codecs::EncodedPart part;
    PartPlace* place;
    uint64_t column;
  };

  struct RowGroup {
    uint64_t number = 0;
    std::vector<Waiting> parts;
    size_t bytes = 0;
    size_t columns = 0;
    bool related = false;
  };

  using RowGroups = std::vector<RowGroup>;

  void Write(RowGroups row_groups);
  void Relate(RowGroup& row_group);
  RowGroup Take(uint64_t row_group) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  RowGroups TakeComplete() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  WriteContext& _ctx;
  const PartOrder _order;
  absl::Mutex _mutex;
  std::deque<PartPlace> _places ABSL_GUARDED_BY(_mutex);
  containers::FlatHashMap<uint64_t, RowGroup> _open ABSL_GUARDED_BY(_mutex);
  RowGroups _complete ABSL_GUARDED_BY(_mutex);
  size_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
};

}  // namespace irs
