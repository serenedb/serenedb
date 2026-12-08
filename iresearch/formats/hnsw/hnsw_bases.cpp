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

#include "iresearch/formats/hnsw/hnsw_bases.hpp"

#include <absl/algorithm/container.h>
#include <faiss/utils/distances.h>

#include <algorithm>
#include <cmath>
#include <utility>

#include "iresearch/formats/hnsw/hnsw_graph.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs {
namespace {

inline constexpr float kNarrowQueryPeak = 16383.f;

float NarrowQuery(std::span<const float> query, TrackedVector<int16_t>& out) {
  float peak = 0.f;
  for (const float v : query) {
    if (!std::isfinite(v)) {
      return 0.f;
    }
    peak = std::max(peak, std::abs(v));
  }
  out.resize(query.size());
  if (peak == 0.f) {
    return 0.f;
  }
  const float scale = kNarrowQueryPeak / peak;
  for (size_t i = 0; i < query.size(); ++i) {
    out[i] = static_cast<int16_t>(std::nearbyint(query[i] * scale));
  }
  return peak / kNarrowQueryPeak;
}

float ByteDot(const int8_t* row, const int16_t* q, uint32_t d) noexcept {
  SDB_ASSERT(d <= kHnswPanoramaMaxDim);
  const auto lanes = [&](uint32_t at) IRS_FORCE_INLINE {
    return __builtin_convertvector(simd::Load<simd::I8x16>(row + at),
                                   simd::I16x16);
  };
  simd::I32x8 acc0{};
  simd::I32x8 acc1{};
  uint32_t i = 0;
  for (; i + 32 <= d; i += 32) {
    acc0 = simd::DotI16<16>(acc0, lanes(i), simd::Load<simd::I16x16>(q + i));
    acc1 = simd::DotI16<16>(acc1, lanes(i + 16),
                            simd::Load<simd::I16x16>(q + i + 16));
  }
  if (i + 16 <= d) {
    acc0 = simd::DotI16<16>(acc0, lanes(i), simd::Load<simd::I16x16>(q + i));
    i += 16;
  }
  const float sum =
    simd::ReduceAdd(__builtin_convertvector(acc0 + acc1, simd::F32x8));
  int32_t tail = 0;
  for (; i < d; ++i) {
    tail += int32_t{row[i]} * q[i];
  }
  return sum + static_cast<float>(tail);
}

struct BasisBox {
  explicit BasisBox(TrackedAllocator<> alloc)
    : budget{alloc}, values{TrackedAllocator<float>{budget}} {}

  LocalBudget budget;
  TrackedVector<float> values;
};

}  // namespace

HnswBases::Basis MakeBasis(
  absl::FunctionRef<TrackedVector<float>(TrackedAllocator<>)> make,
  TrackedAllocator<> alloc) {
  auto box = MakeTrackedShared<BasisBox>(alloc, alloc);
  box->values = make(TrackedAllocator<>{box->budget});
  return {box, &box->values};
}

HnswBases::ByteBasis MakeByteBasis(std::span<const float> basis,
                                   TrackedAllocator<> alloc) {
  const auto d = static_cast<size_t>(
    std::llround(std::sqrt(static_cast<double>(basis.size()))));
  SDB_ASSERT(d * d == basis.size());
  auto bytes = MakeTrackedShared<HnswByteBasis>(alloc, alloc, d);
  for (size_t row = 0; row < d; ++row) {
    const auto values = basis.subspan(row * d, d);
    float peak = 0.f;
    for (const float v : values) {
      peak = std::max(peak, std::abs(v));
    }
    const float scale = peak > 0.f ? peak / 127.f : 1.f;
    bytes->scales[row] = scale;
    for (size_t col = 0; col < d; ++col) {
      bytes->codes[row * d + col] = static_cast<int8_t>(
        std::clamp(std::nearbyint(values[col] / scale), -127.f, 127.f));
    }
  }
  return bytes;
}

HnswBases::ByteBasis HnswBases::Bytes(const Basis& basis) {
  absl::MutexLock lock{&_mutex};
  for (const auto& narrowed : _narrowed) {
    if (narrowed.basis.lock() == basis) {
      if (auto bytes = narrowed.bytes.lock()) {
        return bytes;
      }
    }
  }
  std::erase_if(_narrowed, [](const Narrowed& narrowed) {
    return narrowed.basis.expired() || narrowed.bytes.expired();
  });
  auto bytes = MakeByteBasis(*basis, TrackedAllocator<>{_budget});
  _narrowed.push_back({.basis = basis, .bytes = bytes});
  return bytes;
}

HnswBases::Basis HnswBases::Find(field_id field) const {
  absl::MutexLock lock{&_mutex};
  const auto it = _published.find(field);
  return it == _published.end() ? nullptr : it->second;
}

HnswBases::Basis HnswBases::Publish(field_id field, Basis basis) {
  absl::MutexLock lock{&_mutex};
  auto& slot = _published[field];
  if (!slot) {
    slot = std::move(basis);
  }
  return slot;
}

HnswBases::Basis HnswBases::Share(field_id field, Basis basis) {
  absl::MutexLock lock{&_mutex};
  auto& published = _published[field];
  if (published && absl::c_equal(*published, *basis)) {
    return published;
  }
  for (const auto& loaded : _loaded) {
    if (auto shared = loaded.lock(); shared && absl::c_equal(*shared, *basis)) {
      return shared;
    }
  }
  std::erase_if(_loaded, [](const auto& loaded) { return loaded.expired(); });
  if (published) {
    _loaded.push_back(basis);
  } else {
    published = basis;
  }
  return basis;
}

std::shared_ptr<AnnQueryCache::Rotation> AnnQueryCache::Start(
  TrackedAllocator<> account, const ByteBasis& bytes,
  std::span<const float> query) {
  const auto d = static_cast<uint32_t>(query.size());
  auto rotation =
    MakeTrackedShared<Rotation>(account, account, d, HnswPanoramaLevels(d) + 1);
  if (bytes) {
    rotation->unit = NarrowQuery(query, rotation->narrow);
  }
  return rotation;
}

void AnnQueryCache::Fill(Rotation& rotation, const Basis& basis,
                         const ByteBasis& bytes, std::span<const float> query) {
  const auto d = static_cast<uint32_t>(query.size());
  SDB_ASSERT(basis->size() == size_t{d} * d);
  const bool narrow = bytes && !rotation.narrow.empty();
  const uint32_t slices = HnswPanoramaLevels(d);
  for (auto slice = rotation.next.fetch_add(1, std::memory_order_relaxed);
       slice < slices;
       slice = rotation.next.fetch_add(1, std::memory_order_relaxed)) {
    const uint32_t first = slice * kHnswPanoramaLevel;
    const uint32_t last = std::min(d, first + kHnswPanoramaLevel);
    for (uint32_t row = first; row < last; ++row) {
      rotation.rotated[row] =
        narrow ? bytes->scales[row] * rotation.unit *
                   ByteDot(bytes->codes.data() + size_t{row} * d,
                           rotation.narrow.data(), d)
               : faiss::fvec_inner_product(basis->data() + size_t{row} * d,
                                           query.data(), d);
    }
    if (rotation.done.fetch_add(1, std::memory_order_acq_rel) + 1 == slices) {
      HnswPanoramaTails(rotation.rotated.data(), d, rotation.tails.data());
      rotation.ready.store(true, std::memory_order_release);
      rotation.ready.notify_all();
    }
  }
  rotation.ready.wait(false, std::memory_order_acquire);
}

std::shared_ptr<const PanoramaQuery> AnnQueryCache::Get(
  const Basis& basis, const ByteBasis& bytes, std::span<const float> query) {
  std::shared_ptr<Rotation> rotation;
  {
    absl::MutexLock lock{&_mutex};
    for (const auto& entry : _entries) {
      if (entry.basis == basis) {
        rotation = entry.rotation;
        break;
      }
    }
    if (!rotation) {
      rotation = Start(TrackedAllocator<>{_budget}, bytes, query);
      _entries.push_back({.basis = basis, .rotation = rotation});
    }
  }
  Fill(*rotation, basis, bytes, query);
  return rotation;
}

std::shared_ptr<const PanoramaQuery> AnnQueryCache::Rotate(
  TrackedAllocator<> account, const Basis& basis, const ByteBasis& bytes,
  std::span<const float> query) {
  auto rotation = Start(account, bytes, query);
  Fill(*rotation, basis, bytes, query);
  rotation->narrow.clear();
  rotation->narrow.shrink_to_fit();
  return rotation;
}

std::shared_ptr<const QuantizerCodebook> AnnQueryCache::Codebook(
  TrackedAllocator<> alloc, const QuantizerStats& stats,
  std::span<const float> query) {
  const auto key = stats.CodebookKey();
  if (key.empty()) {
    return stats.MakeCodebook(alloc, query);
  }
  absl::MutexLock lock{&_mutex};
  for (const auto& shared : _codebooks) {
    if (absl::c_equal(shared.stats->CodebookKey(), key)) {
      return shared.codebook;
    }
  }
  auto codebook = stats.MakeCodebook(TrackedAllocator<>{_budget}, query);
  _codebooks.push_back(
    {.stats = stats.shared_from_this(), .codebook = codebook});
  return codebook;
}

std::shared_ptr<const PanoramaQuery> RotateQuery(
  TrackedAllocator<> account, AnnQueryCache* cache,
  const HnswBases::Basis& basis, const HnswBases::ByteBasis& bytes,
  std::span<const float> query) {
  return cache ? cache->Get(basis, bytes, query)
               : AnnQueryCache::Rotate(account, basis, bytes, query);
}

std::shared_ptr<const QuantizerCodebook> QueryCodebook(
  TrackedAllocator<> alloc, AnnQueryCache* cache, const QuantizerStats& stats,
  std::span<const float> query) {
  return cache ? cache->Codebook(alloc, stats, query)
               : stats.MakeCodebook(alloc, query);
}

}  // namespace irs
