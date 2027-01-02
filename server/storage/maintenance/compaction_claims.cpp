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

#include "server/storage/maintenance/compaction_claims.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/utils/meta/type_limits.hpp"

namespace sdb::search {
namespace {

void KeepOneMerge(irs::Compaction& candidates,
                  CompactionClaims::GainsAlone gains_alone) {
  if (candidates.empty()) {
    return;
  }
  const auto* least = *absl::c_min_element(
    candidates, [](const irs::SegmentView* a, const irs::SegmentView* b) {
      return a->LiveDocs() < b->LiveDocs();
    });
  const auto fits = [](uint64_t docs, const irs::SegmentView* candidate) {
    return docs + candidate->LiveDocs() <= irs::doc_limits::kMaxDocs;
  };
  const auto fits_another = [&](const irs::SegmentView* candidate) {
    return candidate != least && fits(least->LiveDocs(), candidate);
  };
  if (absl::c_none_of(candidates, fits_another)) {
    std::erase_if(candidates, [&](const irs::SegmentView* candidate) {
      return !gains_alone(*candidate);
    });
    candidates.resize(std::min<size_t>(candidates.size(), 1));
    return;
  }
  irs::Compaction kept;
  kept.reserve(candidates.size());
  uint64_t docs = 0;
  for (const auto* candidate : candidates) {
    if ((candidate == least || fits_another(candidate)) &&
        fits(docs, candidate)) {
      docs += candidate->LiveDocs();
      kept.push_back(candidate);
    }
  }
  candidates = std::move(kept);
}

}  // namespace

auto CompactionClaims::Claim::operator=(Claim&& other) noexcept -> Claim& {
  if (this != &other) {
    Release();
    _claims = std::exchange(other._claims, nullptr);
    _segments = std::move(other._segments);
  }
  return *this;
}

void CompactionClaims::Claim::Release() noexcept {
  if (!_claims) {
    return;
  }
  absl::MutexLock lock{&_claims->_mutex};
  for (const auto* segment : _segments) {
    _claims->_segments.erase(segment->Id());
  }
  _claims = nullptr;
  _segments.clear();
}

auto CompactionClaims::Take(std::span<const irs::SegmentView> segments,
                            uint64_t bytes_max, Wanted wanted) -> Claim {
  irs::Compaction taken;
  taken.reserve(segments.size());
  uint64_t bytes = 0;
  absl::MutexLock lock{&_mutex};
  for (size_t i = 0; i != segments.size(); ++i) {
    if (bytes_max != 0 && bytes >= bytes_max) {
      break;
    }
    if (wanted(i) && _segments.insert(segments[i].Id()).second) {
      taken.push_back(&segments[i]);
      bytes += segments[i].Base().Bytes();
    }
  }
  if (taken.empty()) {
    return {};
  }
  return {this, std::move(taken)};
}

bool CompactionClaims::AnyClaimed(std::span<const irs::SegmentView> segments,
                                  Wanted wanted) const {
  absl::MutexLock lock{&_mutex};
  for (size_t i = 0; i != segments.size(); ++i) {
    if (_segments.contains(segments[i].Id()) && wanted(i)) {
      return true;
    }
  }
  return false;
}

auto CompactionClaims::Select(const irs::CompactionPolicy& policy,
                              std::span<const irs::SegmentView> segments,
                              size_t inputs_max, Wanted wanted,
                              GainsAlone gains_alone) -> Claim {
  absl::MutexLock lock{&_mutex};
  irs::CompactingSegments unavailable = _segments;
  for (size_t i = 0; i != segments.size(); ++i) {
    if (!wanted(i)) {
      unavailable.insert(segments[i].Id());
    }
  }
  irs::Compaction candidates;
  policy(candidates, segments, unavailable);
  KeepOneMerge(candidates, gains_alone);
  if (candidates.size() > inputs_max) {
    candidates.resize(inputs_max);
  }
  if (candidates.empty()) {
    return {};
  }
  for (const auto* candidate : candidates) {
    if (unavailable.contains(candidate->Id())) {
      return {};
    }
  }
  for (const auto* candidate : candidates) {
    _segments.insert(candidate->Id());
  }
  return {this, std::move(candidates)};
}

}  // namespace sdb::search
