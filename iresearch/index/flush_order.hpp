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

#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

struct DocOrder {
  TrackedVector<uint32_t> new2old;
  TrackedVector<doc_id_t> old2doc;

  bool Empty() const noexcept { return new2old.empty(); }

  doc_id_t NewDoc(uint32_t row) const noexcept {
    SDB_ASSERT(!Empty());
    return old2doc[row];
  }

  void MaskRows(DocumentMaskBuilder& mask, uint32_t from, uint32_t to) const;
};

TrackedVector<uint32_t> FlushOrder(std::span<const SortKey> spec,
                                   ColWriter& columns, uint64_t rows);

uint64_t FlushOrderBytes(std::span<const SortKey> spec,
                         const ColWriter& columns, uint64_t rows) noexcept;

DocOrder MakeDocOrder(TrackedVector<uint32_t> new2old);

}  // namespace irs
