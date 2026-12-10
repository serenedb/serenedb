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

#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct HnswByteBasis {
  HnswByteBasis(TrackedAllocator<> alloc, size_t d)
    : budget{alloc},
      codes(d * d, TrackedAllocator<int8_t>{budget}),
      scales(d, TrackedAllocator<float>{budget}) {}

  LocalBudget budget;
  TrackedVector<int8_t> codes;
  TrackedVector<float> scales;
};

class HnswBases {
 public:
  using Basis = std::shared_ptr<const TrackedVector<float>>;
  using ByteBasis = std::shared_ptr<const HnswByteBasis>;

  explicit HnswBases(TrackedAllocator<> alloc)
    : _budget{alloc},
      _published{TrackedAllocator<>{_budget}},
      _loaded{TrackedAllocator<>{_budget}},
      _narrowed{TrackedAllocator<>{_budget}} {}

  TrackedAllocator<> Account() const noexcept {
    return TrackedAllocator<>{_budget.Parent()};
  }

  Basis Find(field_id field) const;

  Basis Publish(field_id field, Basis basis);

  Basis Share(field_id field, Basis basis);

  ByteBasis Bytes(const Basis& basis);

 private:
  struct Narrowed {
    std::weak_ptr<const TrackedVector<float>> basis;
    std::weak_ptr<const HnswByteBasis> bytes;
  };

  mutable absl::Mutex _mutex;
  LocalBudget _budget;
  containers::TrackedFlatHashMap<field_id, Basis> _published;
  TrackedVector<std::weak_ptr<const TrackedVector<float>>> _loaded;
  TrackedVector<Narrowed> _narrowed;
};

struct BasisBox {
  explicit BasisBox(TrackedAllocator<> alloc)
    : budget{alloc}, values{TrackedAllocator<float>{budget}} {}

  LocalBudget budget;
  TrackedVector<float> values;
};

struct PanoramaQuery {
  PanoramaQuery(TrackedAllocator<> account, size_t rotated_size,
                size_t tails_size)
    : budget{account},
      rotated(rotated_size, TrackedAllocator<float>{budget}),
      tails(tails_size, TrackedAllocator<float>{budget}) {}

  LocalBudget budget;
  TrackedVector<float> rotated;
  TrackedVector<float> tails;
};

class AnnQueryCache {
 public:
  using Basis = HnswBases::Basis;
  using ByteBasis = HnswBases::ByteBasis;

  explicit AnnQueryCache(TrackedAllocator<> alloc) noexcept : _budget{alloc} {}
  AnnQueryCache(const AnnQueryCache& other) noexcept
    : _budget{TrackedAllocator<>{other._budget.Parent()}} {}
  AnnQueryCache& operator=(const AnnQueryCache&) noexcept { return *this; }

  std::shared_ptr<const PanoramaQuery> Get(const Basis& basis,
                                           const ByteBasis& bytes,
                                           std::span<const float> query);

  std::shared_ptr<const QuantizerCodebook> Codebook(
    TrackedAllocator<> alloc, const QuantizerStats& stats,
    std::span<const float> query);

  static std::shared_ptr<const PanoramaQuery> Rotate(
    TrackedAllocator<> account, const Basis& basis, const ByteBasis& bytes,
    std::span<const float> query);

 private:
  struct Rotation final : PanoramaQuery {
    Rotation(TrackedAllocator<> account, size_t rotated_size, size_t tails_size)
      : PanoramaQuery{account, rotated_size, tails_size},
        narrow{TrackedAllocator<int16_t>{budget}} {}

    TrackedVector<int16_t> narrow;
    float unit = 0.f;
    std::atomic_uint32_t next{0};
    std::atomic_uint32_t done{0};
    std::atomic_bool ready{false};
  };

  struct Entry {
    Basis basis;
    std::shared_ptr<Rotation> rotation;
  };

  struct SharedCodebook {
    std::shared_ptr<const QuantizerStats> stats;
    std::shared_ptr<const QuantizerCodebook> codebook;
  };

  static std::shared_ptr<Rotation> Start(TrackedAllocator<> account,
                                         const ByteBasis& bytes,
                                         std::span<const float> query);

  static void Fill(Rotation& rotation, const Basis& basis,
                   const ByteBasis& bytes, std::span<const float> query);

  absl::Mutex _mutex;
  LocalBudget _budget;
  TrackedVector<Entry> _entries{TrackedAllocator<>{_budget}};
  TrackedVector<SharedCodebook> _codebooks{TrackedAllocator<>{_budget}};
};

std::shared_ptr<const PanoramaQuery> RotateQuery(
  TrackedAllocator<> account, AnnQueryCache* cache,
  const HnswBases::Basis& basis, const HnswBases::ByteBasis& bytes,
  std::span<const float> query);

std::shared_ptr<const QuantizerCodebook> QueryCodebook(
  TrackedAllocator<> alloc, AnnQueryCache* cache, const QuantizerStats& stats,
  std::span<const float> query);

}  // namespace irs
