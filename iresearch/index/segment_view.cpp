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

#include "iresearch/index/segment_view.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/lead/impl.hpp"
#include "iresearch/utils/duckdb_engine.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

class SegmentAllDocs : public lead::Node {
 public:
  explicit SegmentAllDocs(doc_id_t docs) noexcept
    : _max_doc{doc_limits::min() + docs - 1} {}

  doc_id_t Next() noexcept final {
    _doc = _doc < _max_doc ? _doc + 1 : doc_limits::eof();
    return _doc;
  }

  doc_id_t Seek(doc_id_t target) noexcept final {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }
    _doc = target <= _max_doc ? target : doc_limits::eof();
    return _doc;
  }

 private:
  const doc_id_t _max_doc;
  doc_id_t _doc = doc_limits::invalid();
};

}  // namespace

SegmentPatches::SegmentPatches(std::vector<FieldPatch> fields)
  : _fields{std::move(fields)} {
  for (const auto& [field, patch] : _fields) {
    _tick = std::max(_tick, patch->MaxTick());
    _docs = std::max(_docs, static_cast<doc_id_t>(patch->Count()));
  }
}

SegmentPatches::~SegmentPatches() = default;

const SegmentPatches::Overlay& SegmentPatches::Get(
  const Segment& segment) const {
  _built.Call([&] {
    const auto& base = segment.Columns();
    auto& overlay = _overlay.emplace();
    overlay.patched.reserve(_fields.size());
    for (const auto& [field, patch] : _fields) {
      if (const auto* column = base.Column(field)) {
        SDB_ASSERT(column->Type() == patch->Type());
        overlay.patched.push_back(
          std::make_unique<const PatchedColumnReader>(*column, patch));
        continue;
      }
      overlay.patched.push_back(std::make_unique<const PatchedColumnReader>(
        std::make_unique<const NullColumnReader>(base.Database(), field,
                                                 patch->Type(), segment.Docs()),
        patch));
    }
    const auto index = [&](const ColumnReader& column) {
      overlay.by_field.emplace(column.Id(), &column);
      overlay.columns.push_back(&column);
    };
    overlay.columns.reserve(base.Columns().size() + overlay.patched.size());
    for (const auto* column : base.Columns()) {
      const auto it = absl::c_find_if(
        overlay.patched,
        [&](const auto& patched) { return patched->Id() == column->Id(); });
      index(it == overlay.patched.end() ? *column : **it);
    }
    for (const auto& column : overlay.patched) {
      if (!base.HasColumn(column->Id())) {
        index(*column);
      }
    }
  });
  return *_overlay;
}

const ColumnReader* SegmentPatches::Column(const Segment& segment,
                                           field_id field) const {
  const auto& by_field = Get(segment).by_field;
  const auto it = by_field.find(field);
  return it == by_field.end() ? nullptr : it->second;
}

SegmentView::SegmentView(const Segment& segment, const DocumentMask* deleted,
                         const SegmentPatches* patches, uint64_t first) noexcept
  : _segment{&segment},
    _deleted{deleted},
    _patches{patches},
    _first{first},
    _live{static_cast<doc_id_t>(segment.Docs() -
                                (deleted ? deleted->Count() : 0))} {}

const SegmentView& SegmentView::Empty() {
  static const Segment kSegment{0, 0, 0,
                                std::make_unique<const SegmentColumns>(
                                  DuckDBEngine::Instance().instance(),
                                  std::vector<std::unique_ptr<ColumnReader>>{}),
                                std::make_unique<const SegmentIndex>()};
  static const SegmentView kView{kSegment, nullptr, nullptr, 0};
  return kView;
}

lead::Node::ptr SegmentView::DocsIterator() const {
  if (!_deleted) {
    return memory::make_managed<SegmentAllDocs>(Docs());
  }
  SDB_ASSERT(!_deleted->Empty());
  const auto live_end = static_cast<doc_id_t>(doc_limits::min() + Docs());
  return ResolveDocsMask(
    _deleted, [&]<DocsMaskType Mask>(Mask docs_mask) -> lead::Node::ptr {
      return memory::make_managed<lead::Impl<detail::LiveDocs<Mask>>>(
        std::move(docs_mask), live_end);
    });
}

}  // namespace irs
