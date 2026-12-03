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
#include "iresearch/utils/memory_arena.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct HnswByteBasis {
  explicit HnswByteBasis(size_t d)
    : codes(d * d, TrackedAllocator<int8_t>{budget}),
      scales(d, TrackedAllocator<float>{budget}) {}

  LocalBudget budget;
  TrackedVector<int8_t> codes;
  TrackedVector<float> scales;
};

class HnswBases {
 public:
  using Basis = std::shared_ptr<const TrackedVector<float>>;
  using ByteBasis = std::shared_ptr<const HnswByteBasis>;

  HnswBases()
    : _published{TrackedAllocator<>{_budget}},
      _loaded{TrackedAllocator<>{_budget}},
      _narrowed{TrackedAllocator<>{_budget}} {}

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

HnswBases::Basis MakeBasis(size_t size,
                           absl::FunctionRef<void(std::span<float>)> fill);

HnswBases::ByteBasis MakeByteBasis(std::span<const float> basis);

struct PanoramaQuery {
  PanoramaQuery(size_t rotated_size, size_t tails_size)
    : rotated(rotated_size, TrackedAllocator<float>{budget}),
      tails(tails_size, TrackedAllocator<float>{budget}) {}

  LocalBudget budget;
  TrackedVector<float> rotated;
  TrackedVector<float> tails;
};

class AnnQueryCache {
 public:
  using Basis = HnswBases::Basis;
  using ByteBasis = HnswBases::ByteBasis;

  AnnQueryCache() = default;
  AnnQueryCache(const AnnQueryCache&) noexcept {}
  AnnQueryCache& operator=(const AnnQueryCache&) noexcept { return *this; }

  std::shared_ptr<const PanoramaQuery> Get(const Basis& basis,
                                           const ByteBasis& bytes,
                                           std::span<const float> query);

  std::shared_ptr<const QuantizerCodebook> Codebook(
    TrackedAllocator<> alloc, const QuantizerStats& stats,
    std::span<const float> query);

 private:
  struct Entry {
    Entry(Basis basis, std::shared_ptr<PanoramaQuery> query)
      : basis{std::move(basis)},
        query{std::move(query)},
        narrow{TrackedAllocator<int16_t>{this->query->budget}} {}

    Basis basis;
    std::shared_ptr<PanoramaQuery> query;
    TrackedVector<int16_t> narrow;
    float unit = 0.f;
    std::atomic_uint32_t next{0};
    std::atomic_uint32_t done{0};
    std::atomic_bool ready{false};
    Entry* older = nullptr;
  };

  struct SharedCodebook {
    std::span<const byte_type> key;
    std::shared_ptr<const QuantizerCodebook> codebook;
    SharedCodebook* older = nullptr;
  };

  absl::Mutex _mutex;
  LocalBudget _budget;
  OwnedArena _arena{TrackedAllocator<>{_budget}};
  Entry* _entries = nullptr;
  SharedCodebook* _codebooks = nullptr;
};

std::shared_ptr<const PanoramaQuery> RotateQuery(
  AnnQueryCache* cache, const HnswBases::Basis& basis,
  const HnswBases::ByteBasis& bytes, std::span<const float> query);

std::shared_ptr<const QuantizerCodebook> QueryCodebook(
  TrackedAllocator<> alloc, AnnQueryCache* cache, const QuantizerStats& stats,
  std::span<const float> query);

}  // namespace irs
