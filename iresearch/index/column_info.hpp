////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/container/inlined_vector.h>

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

enum class VectorMetric : uint8_t {
  L2Sqr = 0,
  InnerProduct,
  Cosine,
  L1,
};

enum class VectorQuantization : uint8_t {
  None = 0,
  SQ8,
  SQ4,
  PQ,
  RaBitQ,
  TQ,
  USQ8,
  USQ4,
  BQ,
  OSQ,
  FP16,
  BF16,
};

constexpr bool IsHalfFloat(VectorQuantization q) noexcept {
  return q == VectorQuantization::FP16 || q == VectorQuantization::BF16;
}

constexpr bool IsUniformScalar(VectorQuantization q) noexcept {
  return q == VectorQuantization::USQ8 || q == VectorQuantization::USQ4;
}

constexpr bool IsScalar(VectorQuantization q) noexcept {
  return q == VectorQuantization::SQ8 || q == VectorQuantization::SQ4 ||
         IsUniformScalar(q);
}

inline constexpr uint32_t kRaBitQMinBits = 1;
inline constexpr uint32_t kRaBitQMaxBits = 9;

inline constexpr uint32_t kTQMinBits = 1;
inline constexpr uint32_t kTQMaxBits = 5;
inline constexpr uint32_t kTQDefaultBits = 3;

constexpr bool TQBitsValid(uint32_t bits) noexcept {
  return bits >= kTQMinBits && bits <= kTQMaxBits;
}

constexpr bool TQHalfBitValid(uint32_t bits) noexcept { return bits == 1; }

inline constexpr uint32_t kBQDefaultBits = 1;
inline constexpr uint32_t kBQDefaultQueryBits = 1;

constexpr bool BQBitsValid(uint32_t bits, bool half_bit) noexcept {
  return half_bit ? bits == 1 : bits == 1 || bits == 2;
}

constexpr bool BQQueryBitsValid(uint32_t bits) noexcept {
  return bits == 1 || bits == 4 || bits == 8;
}

inline constexpr uint32_t kOSQDefaultBits = 1;

constexpr bool OSQBitsValid(uint32_t bits) noexcept {
  return bits == 1 || bits == 2 || bits == 4 || bits == 7 || bits == 8;
}

constexpr uint32_t OSQDefaultQueryBits(uint32_t bits) noexcept {
  return bits <= 4 ? 4 : bits;
}

constexpr bool OSQQueryBitsValid(uint32_t bits, uint32_t query_bits) noexcept {
  return bits <= 4 ? query_bits == 4 || query_bits == 8 : query_bits == bits;
}

constexpr VectorMetric EffectiveQuantMetric(VectorMetric metric) noexcept {
  return metric == VectorMetric::Cosine ? VectorMetric::InnerProduct : metric;
}

struct QuantMetricAxis : Axis<VectorMetric::L2Sqr, VectorMetric::InnerProduct> {
  static constexpr VectorMetric Of(VectorMetric metric) noexcept {
    return EffectiveQuantMetric(metric);
  }
};

struct RawMetricAxis
  : Axis<VectorMetric::L2Sqr, VectorMetric::InnerProduct, VectorMetric::L1> {
  static constexpr VectorMetric Of(VectorMetric metric) noexcept {
    return EffectiveQuantMetric(metric);
  }
};

enum class FieldKind : uint8_t {
  None = 0,
  Index,
  Column,
};

enum class AnnKind : uint8_t {
  Ivf = 0,
  Hnsw,
};

enum class HnswFilterMode : uint8_t {
  Auto = 0,
  Walk,
  Scan,
  Prune,
  TwoHop,
  Bridge,
};

enum class HnswColumnFilter : uint8_t {
  Auto = 0,
  Fold,
  Read,
};

struct AnnInfo {
  struct Quantizer {
    VectorQuantization kind = VectorQuantization::None;
    uint32_t pq_m = 0;
    uint32_t nb_bits = 0;
    bool half_bit = false;
    uint32_t query_bits = 0;

    friend bool operator==(const Quantizer&, const Quantizer&) = default;
  };

  AnnKind kind = AnnKind::Ivf;

  field_id index_id = field_limits::invalid();
  field_id column_id = field_limits::invalid();

  // dimensionality of the data
  int d = 0;

  VectorMetric metric = VectorMetric::L2Sqr;
  Quantizer quant;

  float sample_factor = 0;

  uint32_t posting_size = 0;

  uint32_t m = 0;
  uint32_t ef_construction = 0;

  friend bool operator==(const AnnInfo&, const AnnInfo&) = default;
};

enum class DistinctStats : uint8_t {
  None,
  Sampled,
  Exact,
};

enum class CompressionKind : uint8_t {
  Default,
  Compact,
  None,
};

struct Compression {
  static constexpr float kOfStorage = -1;
  static constexpr float kLeastNs = 0.2F;

  static const Compression Default;
  static const Compression Compact;
  static const Compression None;

  auto operator<=>(const Compression&) const = default;

  Compression For(bool remote) const noexcept {
    constexpr float kOfLocal = 0.6F;
    constexpr float kOfRemote = 2;
    if (kind != CompressionKind::Compact) {
      return {.kind = kind, .ns_per_bit = kLeastNs};
    }
    return {.kind = kind,
            .ns_per_bit = ns_per_bit != kOfStorage ? ns_per_bit
                          : remote                 ? kOfRemote
                                                   : kOfLocal};
  }

  CompressionKind kind = CompressionKind::Default;
  float ns_per_bit = kOfStorage;
};

inline constexpr Compression Compression::Default{};
inline constexpr Compression Compression::Compact{.kind =
                                                    CompressionKind::Compact};
inline constexpr Compression Compression::None{.kind = CompressionKind::None};

struct ColumnOptions {
  bool skip_validity = false;
  Compression compression;
  DistinctStats distinct = DistinctStats::None;
  std::optional<AnnInfo> ann_info;
};

using ColumnOptionsProvider = std::function<ColumnOptions(field_id)>;

using NormColumnIdProvider = std::function<field_id(field_id)>;

using AnnFieldsByColumn =
  containers::FlatHashMap<field_id, absl::InlinedVector<field_id, 1>>;

// Per-column encoding config the writer consults at flush + merge time. The
// host supplies one per operation, so a long-lived writer is never coupled to
// its mutable metadata.
class IndexFieldOptions {
 public:
  uint32_t row_group_size = duckdb::DEFAULT_ROW_GROUP_SIZE;
  AnnFieldsByColumn anns;

  std::span<const field_id> AnnFields(field_id column) const noexcept {
    const auto it = anns.find(column);
    return it == anns.end() ? std::span<const field_id>{} : it->second;
  }

  virtual ~IndexFieldOptions() = default;
  virtual ColumnOptions GetColumnOptions(field_id id) const = 0;
  virtual field_id GetNormColumnId(field_id id) const = 0;
  virtual FieldKind GetFieldKind(field_id) const { return FieldKind::Index; }

  // Segment reuse gate: two writes share a segment only if their options are
  // equal (a segment must not mix encodings). Default is pointer identity --
  // COW means an unchanged config is the same object.
  virtual bool EqualOptions(const IndexFieldOptions& other) const noexcept {
    return this == &other;
  }
};

// May `next` resume a segment opened under `prev`? nullptr `next` is the
// fallback path that never varies, so it always matches.
inline bool CompatibleFieldOptions(const IndexFieldOptions* prev,
                                   const IndexFieldOptions* next) noexcept {
  if (!next || prev == next) {
    return true;
  }
  return prev && prev->EqualOptions(*next);
}

// Adapts the std::function providers to IndexFieldOptions; the writer's
// fallback.
class FunctionFieldOptions final : public IndexFieldOptions {
 public:
  FunctionFieldOptions(ColumnOptionsProvider column_options,
                       NormColumnIdProvider norm_column_id,
                       uint32_t row_group_size, AnnFieldsByColumn anns) noexcept
    : _column_options{std::move(column_options)},
      _norm_column_id{std::move(norm_column_id)} {
    this->row_group_size = row_group_size;
    this->anns = std::move(anns);
  }

  ColumnOptions GetColumnOptions(field_id id) const final {
    return _column_options ? _column_options(id) : ColumnOptions{};
  }
  field_id GetNormColumnId(field_id id) const final {
    return _norm_column_id ? _norm_column_id(id) : field_limits::invalid();
  }

 private:
  ColumnOptionsProvider _column_options;
  NormColumnIdProvider _norm_column_id;
};

}  // namespace irs
