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

#include "iresearch/formats/norm/reader.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/patches.hpp"
#include "iresearch/index/segment/segment.hpp"

namespace irs {

class SegmentView {
 public:
  SegmentView(const Segment& segment, const DocumentMask* deleted,
              const SegmentPatches* patches, uint64_t first) noexcept
    : _segment{&segment},
      _deleted{deleted},
      _patches{patches},
      _first{first},
      _live{static_cast<uint32_t>(segment.Docs() -
                                  (deleted ? deleted->Count() : 0))} {}

  static const SegmentView& Empty();

  const Segment& Base() const noexcept { return *_segment; }
  uint64_t Id() const noexcept { return _segment->Id(); }
  uint32_t Docs() const noexcept { return _segment->Docs(); }
  uint32_t LiveDocs() const noexcept { return _live; }
  bool HasDeletes() const noexcept { return _live != _segment->Docs(); }
  uint64_t FirstRow() const noexcept { return _first; }
  const DocumentMask* Deleted() const noexcept { return _deleted; }
  const SegmentPatches* Patches() const noexcept { return _patches; }
  uint32_t PatchedDocs() const noexcept {
    return _patches ? _patches->Docs() : 0;
  }
  bool HasChanges() const noexcept {
    return HasDeletes() || PatchedDocs() != 0;
  }

  std::span<const ColumnReader* const> Columns() const {
    return _patches ? _patches->Columns(*_segment)
                    : _segment->Reader().Columns();
  }
  const ColumnReader* Column(field_id field) const {
    return _patches ? _patches->Column(*_segment, field)
                    : _segment->Column(field);
  }
  NormReader::ptr Norms(field_id field) const {
    return _segment->Reader().Norms().Reader(field);
  }
  std::span<const field_id> FieldIds() const { return _segment->FieldIds(); }
  std::span<const TermReader* const> Fields(field_id field) const {
    return _segment->Fields(field);
  }
  const TermReader* Field(field_id field, DictRef dict = {}) const {
    return _segment->Field(field, dict);
  }
  const HnswIndex* Hnsw(field_id field) const { return _segment->Hnsw(field); }
  const CentroidsTree* Centroids(field_id field) const {
    return _segment->Centroids(field);
  }
  lead::Node::ptr DocsIterator() const;

 private:
  const Segment* _segment;
  const DocumentMask* _deleted;
  const SegmentPatches* _patches;
  uint64_t _first;
  uint32_t _live;
};

}  // namespace irs
