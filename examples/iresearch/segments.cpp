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

#include "segments.h"

#include <absl/algorithm/container.h>

#include <iresearch/common/file_system.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/tracked.hpp>
#include <string>
#include <utility>

namespace examples {
namespace {

class NumberedNorms final : public irs::IndexFieldOptions {
 public:
  irs::ColumnOptions GetColumnOptions(irs::field_id) const final { return {}; }
  irs::field_id GetNormColumnId(irs::field_id) const final {
    return _next.fetch_add(1, std::memory_order_relaxed);
  }

 private:
  mutable std::atomic<irs::field_id> _next{0};
};

}  // namespace

Segments::Segments(duckdb::DatabaseInstance& db, std::string_view root)
  : _directory{std::make_shared<const irs::SegmentDirectory>(
      db, duckdb::FileSystem::GetFileSystem(db), std::string{root},
      std::make_shared<irs::ReleasedSegments>(),
      std::make_shared<irs::HnswBases>(irs::GlobalAccount()), false)},
    _fields{std::make_shared<const NumberedNorms>()},
    _ids{std::make_unique<std::atomic_uint64_t>(0)} {}

irs::SegmentSession Segments::Session() const {
  irs::SegmentSession session{_directory, {}, *_ids, {}, irs::GlobalAccount()};
  session.SetFieldOptions(_fields);
  return session;
}

void Segments::Add(std::span<const irs::WrittenSegment> segments) {
  for (const auto& segment : segments) {
    if (segment.segment) {
      _segments.push_back(segment);
    }
  }
  Rebuild();
}

void Segments::Remove(const irs::DocRemoval& removal) {
  for (const auto& group : removal.groups) {
    const auto it =
      absl::c_find_if(_segments, [&](const irs::WrittenSegment& segment) {
        return segment.segment->Id() == group.segment;
      });
    if (it == _segments.end()) {
      continue;
    }
    irs::DocumentMaskBuilder deleted{group.docs};
    if (it->deleted) {
      deleted.Merge(*it->deleted);
    }
    if (deleted.Count() >= it->segment->Docs()) {
      _segments.erase(it);
      continue;
    }
    it->deleted =
      std::make_shared<const irs::DocumentMask>(std::move(deleted).Finish());
  }
  Rebuild();
}

size_t Segments::Merge(const irs::CompactionPolicy& policy) {
  irs::Compaction candidates;
  policy(candidates, _views, {});
  if (candidates.empty()) {
    return 0;
  }
  std::vector<irs::SegmentView> sources;
  std::vector<size_t> merged;
  sources.reserve(candidates.size());
  merged.reserve(candidates.size());
  for (const auto* candidate : candidates) {
    sources.push_back(*candidate);
    merged.push_back(static_cast<size_t>(candidate - _views.data()));
  }
  irs::LocalBudget budget{irs::GlobalAccount()};
  irs::MergeWriter merger{_directory,
                          {.field_options = _fields.get()},
                          irs::TrackedAllocator<>{budget}};
  merger.Reset(sources);
  auto segment = merger.Flush(irs::NextSegmentId(*_ids));
  absl::c_sort(merged, std::greater<>{});
  for (const auto index : merged) {
    _segments.erase(_segments.begin() + static_cast<ptrdiff_t>(index));
  }
  if (segment.segment) {
    _segments.push_back(std::move(segment));
  }
  Rebuild();
  irs::RemoveReleased(_directory->Fs(), _directory->Root(),
                      *_directory->Released());
  return candidates.size();
}

uint64_t Segments::Docs() const noexcept {
  uint64_t docs = 0;
  for (const auto& view : _views) {
    docs += view.Docs();
  }
  return docs;
}

uint64_t Segments::LiveDocs() const noexcept {
  uint64_t docs = 0;
  for (const auto& view : _views) {
    docs += view.LiveDocs();
  }
  return docs;
}

void Segments::Rebuild() {
  _views.clear();
  _views.reserve(_segments.size());
  for (const auto& segment : _segments) {
    _views.push_back(segment.View());
  }
}

}  // namespace examples
