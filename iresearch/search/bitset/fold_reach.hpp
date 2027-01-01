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
#include <memory>
#include <utility>

#include "iresearch/search/bitset/joint_fold.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace irs::detail {

using FoldPtr = std::shared_ptr<const BitsetStorage>;

struct FoldKey {
  const void* terms = nullptr;
  const void* filters = nullptr;
  size_t term_count = 0;
  size_t filter_count = 0;
  bool masked = false;

  bool operator==(const FoldKey&) const = default;
};

template<typename H>
H AbslHashValue(H h, const FoldKey& key) {
  return H::combine(std::move(h), key.terms, key.filters, key.term_count,
                    key.filter_count, key.masked);
}

struct ListExtents {
  double docs = 0;
  double read = 0;
  double long_read = 0;
  double windows = 0;
  double probe = 0;
  double build = 0;
};

class SegmentFolds {
 public:
  explicit SegmentFolds(double share, double threads = 1) noexcept
    : _share{share}, _threads{threads} {}

  double Share() const noexcept { return _share; }

  double Threads() const noexcept { return _threads; }

  template<typename Make>
  FoldPtr Get(const FoldKey& key, Make&& make) {
    return At(key).set.Get(std::forward<Make>(make));
  }

  FoldPtr Find(const FoldKey& key) {
    absl::MutexLock lock{&_mutex};
    const auto it = _folds.find(key);
    return it != _folds.end() && it->second.set.Done() ? it->second.set.Value()
                                                       : nullptr;
  }

  template<typename Join, typename Make>
  FoldPtr GetTogether(const FoldKey& key, Join&& join, Make&& make) {
    auto& lists = At(key);
    if (!lists.set.Done()) {
      join(lists.joint);
    }
    return lists.set.Get(
      [&] { return lists.joint.Failed() ? make() : lists.joint.Publish(); });
  }

  template<typename Make>
  ListExtents Extents(const FoldKey& key, Make&& make) {
    return At(key).extents.Get(std::forward<Make>(make));
  }

  bool Has(const FoldKey& key) {
    absl::MutexLock lock{&_mutex};
    const auto it = _folds.find(key);
    return it != _folds.end() && it->second.set.TryGet();
  }

  void Clear() {
    absl::MutexLock lock{&_mutex};
    _folds.clear();
  }

 private:
  struct Lists {
    Lazy<FoldPtr> set;
    Lazy<ListExtents> extents;
    JointFold joint;
  };

  Lists& At(const FoldKey& key) {
    absl::MutexLock lock{&_mutex};
    return _folds[key];
  }

  double _share;
  double _threads;
  absl::Mutex _mutex;
  containers::NodeHashMap<FoldKey, Lists> _folds ABSL_GUARDED_BY(_mutex);
};

struct FoldReach {
  constexpr explicit(false)
    FoldReach(doc_id_t span, SegmentFolds* folds = nullptr) noexcept
    : span{span}, folds{folds} {}

  doc_id_t span;
  SegmentFolds* folds;
};

inline constinit thread_local FoldReach gFoldReach = 0;

class FoldReachScope {
 public:
  explicit FoldReachScope(FoldReach reach) noexcept
    : _saved{std::exchange(gFoldReach, reach)} {}

  FoldReachScope(const FoldReachScope&) = delete;
  FoldReachScope& operator=(const FoldReachScope&) = delete;

  ~FoldReachScope() { gFoldReach = _saved; }

 private:
  FoldReach _saved;
};

inline bool FoldReachesSegment(doc_id_t docs_count) noexcept {
  return gFoldReach.span == 0 || gFoldReach.span >= docs_count;
}

inline doc_id_t FoldParts(doc_id_t docs_count) noexcept {
  return FoldReachesSegment(docs_count)
           ? 1
           : (docs_count + gFoldReach.span - 1) / gFoldReach.span;
}

inline double FoldShare(doc_id_t docs_count) noexcept {
  if (gFoldReach.folds) {
    return gFoldReach.folds->Share();
  }
  return FoldReachesSegment(docs_count) ? 1.0 : 0.0;
}

inline bool FoldIsBuilt(const FoldKey& key) {
  return gFoldReach.folds && gFoldReach.folds->Has(key);
}

template<typename Make>
FoldPtr MakeFold(const FoldKey& key, Make&& make) {
  auto* const folds = gFoldReach.folds;
  const FoldReachScope whole{0};
  const auto build = [&] { return make(folds != nullptr); };
  return folds ? folds->Get(key, build) : build();
}

}  // namespace irs::detail
