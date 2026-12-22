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

#include <atomic>
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "storage.h"

namespace examples {

class Segments {
 public:
  Segments(Storage& storage, std::string_view root);

  irs::SegmentSession Session() const;
  void Add(std::span<const irs::WrittenSegment> segments);
  void Remove(const irs::DocRemoval& removal);
  size_t Merge(const irs::CompactionPolicy& policy);

  operator std::span<const irs::SegmentView>() const noexcept { return _views; }
  size_t size() const noexcept { return _views.size(); }
  const irs::SegmentView& operator[](size_t i) const noexcept {
    return _views[i];
  }
  auto begin() const noexcept { return _views.begin(); }
  auto end() const noexcept { return _views.end(); }
  uint64_t Docs() const noexcept;
  uint64_t LiveDocs() const noexcept;

 private:
  void Rebuild();

  std::shared_ptr<const irs::SegmentDirectory> _directory;
  std::shared_ptr<const irs::IndexFieldOptions> _fields;
  std::unique_ptr<std::atomic_uint64_t> _ids;
  std::vector<irs::WrittenSegment> _segments;
  std::vector<irs::SegmentView> _views;
};

}  // namespace examples
