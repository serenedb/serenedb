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

#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/column_patch.hpp"
#include "iresearch/formats/column/norm_reader.hpp"
#include "iresearch/index/document_mask.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment.hpp"
#include "iresearch/utils/blocking_once.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

class SegmentPatches {
 public:
  explicit SegmentPatches(std::vector<FieldPatch> fields);
  SegmentPatches(const SegmentPatches&) = delete;
  SegmentPatches& operator=(const SegmentPatches&) = delete;
  ~SegmentPatches();

  std::span<const FieldPatch> Fields() const noexcept { return _fields; }
  uint64_t Tick() const noexcept { return _tick; }
  doc_id_t Docs() const noexcept { return _docs; }

  std::span<const ColumnReader* const> Columns(const Segment& segment) const {
    return Get(segment).columns;
  }
  const ColumnReader* Column(const Segment& segment, field_id field) const;

 private:
  struct Overlay {
    std::vector<std::unique_ptr<const ColumnReader>> patched;
    std::vector<const ColumnReader*> columns;
    containers::FlatHashMap<field_id, const ColumnReader*> by_field;
  };

  const Overlay& Get(const Segment& segment) const;

  std::vector<FieldPatch> _fields;
  uint64_t _tick = 0;
  doc_id_t _docs = 0;
  mutable BlockingOnce _built;
  mutable std::optional<Overlay> _overlay;
};

class SegmentView {
 public:
  SegmentView(const Segment& segment, const DocumentMask* deleted,
              const SegmentPatches* patches, uint64_t first) noexcept;

  static const SegmentView& Empty();

  const Segment& Base() const noexcept { return *_segment; }
  uint64_t Id() const noexcept { return _segment->Id(); }
  doc_id_t Docs() const noexcept { return _segment->Docs(); }
  doc_id_t LiveDocs() const noexcept { return _live; }
  bool HasDeletes() const noexcept { return _live != _segment->Docs(); }
  uint64_t FirstRow() const noexcept { return _first; }
  const DocumentMask* Deleted() const noexcept { return _deleted; }
  const SegmentPatches* Patches() const noexcept { return _patches; }
  doc_id_t PatchedDocs() const noexcept {
    return _patches ? _patches->Docs() : 0;
  }

  std::span<const ColumnReader* const> Columns() const {
    return _patches ? _patches->Columns(*_segment)
                    : _segment->Columns().Columns();
  }
  const ColumnReader* Column(field_id field) const {
    return _patches ? _patches->Column(*_segment, field)
                    : _segment->Column(field);
  }
  NormReader::ptr Norms(field_id field) const {
    return _segment->Columns().Norms(field);
  }
  std::span<const field_id> FieldIds() const { return _segment->FieldIds(); }
  std::span<const TermReader* const> Fields(field_id field) const {
    return _segment->Fields(field);
  }
  const TermReader* Field(field_id field, DictRef dict = {}) const {
    return _segment->Field(field, dict);
  }
  const AnnIndex* Ann(field_id field) const { return _segment->Ann(field); }
  lead::Node::ptr DocsIterator() const;

 private:
  const Segment* _segment;
  const DocumentMask* _deleted;
  const SegmentPatches* _patches;
  uint64_t _first;
  doc_id_t _live;
};

}  // namespace irs
