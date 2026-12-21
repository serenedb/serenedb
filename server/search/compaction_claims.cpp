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

#include "search/compaction_claims.h"

#include <absl/algorithm/container.h>

#include <iresearch/utils/type_limits.hpp>

namespace sdb::search {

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

auto CompactionClaims::FloorGuard::operator=(FloorGuard&& other) noexcept
  -> FloorGuard& {
  if (this != &other) {
    Release();
    _claims = std::exchange(other._claims, nullptr);
    _floor = other._floor;
  }
  return *this;
}

void CompactionClaims::FloorGuard::Release() noexcept {
  if (!_claims) {
    return;
  }
  absl::MutexLock lock{&_claims->_mutex};
  _claims->_floor = 0;
  _claims = nullptr;
}

bool CompactionClaims::FloorGuard::Arm(
  const std::atomic_uint64_t& ids) noexcept {
  SDB_ASSERT(_claims && _floor == kPendingFloor);
  absl::MutexLock lock{&_claims->_mutex};
  if (!_claims->_segments.empty()) {
    return false;
  }
  _floor = ids.load(std::memory_order_relaxed);
  _claims->_floor = _floor;
  return true;
}

auto CompactionClaims::ClaimFloor() -> FloorGuard {
  absl::MutexLock lock{&_mutex};
  SDB_ASSERT(_floor == 0);
  _floor = kPendingFloor;
  return {*this, kPendingFloor};
}

bool CompactionClaims::Compacting() const {
  absl::MutexLock lock{&_mutex};
  return !_segments.empty();
}

bool CompactionClaims::Claimed(uint64_t id) const {
  absl::MutexLock lock{&_mutex};
  return _segments.contains(id);
}

void CompactionClaims::Pin(std::span<const uint64_t> ids) {
  absl::MutexLock lock{&_mutex};
  for (const auto id : ids) {
    ++_pinned[id];
  }
}

void CompactionClaims::Unpin(std::span<const uint64_t> ids) noexcept {
  absl::MutexLock lock{&_mutex};
  for (const auto id : ids) {
    const auto it = _pinned.find(id);
    SDB_ASSERT(it != _pinned.end());
    if (--it->second == 0) {
      _pinned.erase(it);
    }
  }
}

auto CompactionClaims::Select(const irs::CompactionPolicy& policy,
                              std::span<const irs::SegmentView> segments,
                              size_t inputs_max) -> Claim {
  absl::MutexLock lock{&_mutex};
  irs::CompactingSegments blocked;
  for (const auto& segment : segments) {
    const auto id = segment.Id();
    if ((_floor != 0 && id <= _floor) || _pinned.contains(id)) {
      blocked.insert(id);
    }
  }
  irs::CompactingSegments unavailable = _segments;
  unavailable.insert(blocked.begin(), blocked.end());
  irs::Compaction candidates;
  policy(candidates, segments, unavailable);
  std::erase_if(candidates, [&](const irs::SegmentView* candidate) {
    return blocked.contains(candidate->Id());
  });
  uint64_t docs = 0;
  candidates.erase(absl::c_find_if(candidates,
                                   [&](const irs::SegmentView* candidate) {
                                     docs += candidate->LiveDocs();
                                     return docs > irs::doc_limits::kMaxDocs;
                                   }),
                   candidates.end());
  if (candidates.size() > inputs_max) {
    candidates.resize(inputs_max);
  }
  if (candidates.empty() ||
      (candidates.size() == 1 && !candidates.front()->HasDeletes() &&
       candidates.front()->PatchedDocs() == 0)) {
    return {};
  }
  for (const auto* candidate : candidates) {
    if (_segments.contains(candidate->Id())) {
      return {};
    }
  }
  for (const auto* candidate : candidates) {
    _segments.insert(candidate->Id());
  }
  return {this, std::move(candidates)};
}

}  // namespace sdb::search
