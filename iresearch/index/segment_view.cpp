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

#include <utility>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/lead/impl.hpp"
#include "iresearch/utils/duckdb_engine.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

class SegmentAllDocs final : public lead::Node {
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

const SegmentView& SegmentView::Empty() {
  static const Segment kSegment{
    0, 0, 0,
    MakeTrackedShared<const SegmentColumns>(GlobalAccount(),
                                            DuckDBEngine::Instance().instance(),
                                            nullptr, ColFooter{}),
    MakeTrackedShared<const SegmentIndex>(GlobalAccount(), GlobalAccount())};
  static const SegmentView kView{kSegment, nullptr, nullptr, 0};
  return kView;
}

lead::Node::ptr SegmentView::DocsIterator(PlanMemory& memory) const {
  if (!_deleted) {
    return MakeArenaUnique<SegmentAllDocs>(memory, Docs());
  }
  SDB_ASSERT(!_deleted->Empty());
  const auto live_end = static_cast<doc_id_t>(doc_limits::min() + Docs());
  return ResolveDocsMask(
    _deleted, [&]<DocsMaskType Mask>(Mask docs_mask) -> lead::Node::ptr {
      return MakeArenaUnique<lead::Impl<detail::LiveDocs<Mask>>>(
        memory, std::move(docs_mask), live_end);
    });
}

}  // namespace irs
