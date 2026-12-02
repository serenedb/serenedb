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

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <array>
#include <duckdb/common/types.hpp>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs::codecs {
namespace {

using duckdb::PhysicalType;
using enum duckdb::CompressionType;

struct Variant {
  uint8_t function = 0;
  uint8_t option = 0;
  uint8_t level = 0;
  double price = 1.0;
};

struct Candidate {
  duckdb::CompressionType codec = COMPRESSION_UNCOMPRESSED;
  double price = 1.0;
  std::span<const Variant> variants = {};
};

constexpr double kLeastShift = 1.1;

struct Candidates {
  std::span<const Candidate> flush;
  std::span<const Candidate> merge;
  Features (*features)(ColumnDataCheckpointData& data) = nullptr;
  double least_shift = kLeastShift;
  uint64_t (*input)(ColumnDataCheckpointData& data) = nullptr;
};

constexpr double kLz4Price = 1.05;
constexpr double kZstdPrice = 1.15;
constexpr double kRoaringPrice = 2.0;
constexpr double kLeastTextShift = 1.5;
constexpr double kVariantPrice = 1.03;

constexpr Variant kFrames[] = {
  {.level = 4},
  {.level = 6, .price = kVariantPrice},
};

constexpr Variant kDictionaryFrames[] = {
  {.level = 4},
  {.option = text::kSorted, .level = 4},
  {.level = 6, .price = kVariantPrice},
  {.option = text::kSorted, .level = 6, .price = kVariantPrice},
};

constexpr Variant kFreshFrames[] = {
  {.level = 1},
  {.option = text::kWide, .level = 1, .price = kVariantPrice},
};

constexpr Variant kFreshDictionaryFrames[] = {
  {.level = 1},
  {.option = text::kSorted, .level = 1},
  {.option = text::kWide, .level = 1, .price = kVariantPrice},
  {.option = text::kSorted | text::kWide, .level = 1, .price = kVariantPrice},
};

constexpr Variant kNamedDictionaryFrames[] = {
  {},
  {.option = text::kSorted, .price = kVariantPrice},
};

constexpr double kCodeRunPrice = 1.5;

constexpr Variant kCodeRuns[] = {
  {.function = 0, .price = kCodeRunPrice},
  {.function = 1, .option = numeric::kLongRuns},
};

constexpr Candidate kLightweightRows[] = {
  {COMPRESSION_UNCOMPRESSED},
  {COMPRESSION_ROARING, kRoaringPrice},
};

constexpr Candidate kBoolRows[] = {
  {COMPRESSION_UNCOMPRESSED},
  {COMPRESSION_BITPACKING},
  {COMPRESSION_RLE},
  {COMPRESSION_ROARING, kRoaringPrice},
};

constexpr Candidate kIntegerRows[] = {
  {COMPRESSION_UNCOMPRESSED},
  {COMPRESSION_BITPACKING},
  {COMPRESSION_RLE},
  {COMPRESSION_COL_DICT},
  {COMPRESSION_LZ4, kLz4Price},
  {COMPRESSION_COL_RLE_LZ4, kLz4Price},
  {COMPRESSION_DICT_LZ4, kLz4Price},
  {COMPRESSION_ZSTD, kZstdPrice},
  {COMPRESSION_COL_RLE_ZSTD, kZstdPrice},
  {COMPRESSION_DICT_ZSTD, kZstdPrice},
};

constexpr Candidate kFreshIntegerRows[] = {
  {COMPRESSION_UNCOMPRESSED},
  {COMPRESSION_BITPACKING},
  {COMPRESSION_RLE},
  {COMPRESSION_COL_DICT},
  {COMPRESSION_LZ4, kLz4Price},
  {COMPRESSION_COL_RLE_LZ4, kLz4Price},
  {COMPRESSION_DICT_LZ4, kLz4Price},
};

constexpr Candidate kFloatRows[] = {
  {COMPRESSION_UNCOMPRESSED}, {COMPRESSION_ALP}, {COMPRESSION_ALPRD},
  {COMPRESSION_BITPACKING},   {COMPRESSION_RLE}, {COMPRESSION_COL_DICT},
};

constexpr Candidate kTextRows[] = {
  {COMPRESSION_DICT_FSST},
  {COMPRESSION_DICT_LZ4, 1.0, kDictionaryFrames},
  {COMPRESSION_FSST},
  {COMPRESSION_LZ4, kLz4Price, kFrames},
};

constexpr Candidate kFreshTextRows[] = {
  {COMPRESSION_DICT_FSST},
  {COMPRESSION_DICT_LZ4, kLz4Price, kFreshDictionaryFrames},
  {COMPRESSION_FSST},
  {COMPRESSION_LZ4, kLz4Price, kFreshFrames},
};

constexpr Candidate kCodeRows[] = {
  {COMPRESSION_BITPACKING},
  {COMPRESSION_RLE, 1.0, kCodeRuns},
};

constexpr Candidates kLightweight{
  .flush = kLightweightRows,
  .merge = kLightweightRows,
};

constexpr Candidates kBool{
  .flush = kBoolRows,
  .merge = kBoolRows,
};

constexpr Candidates kInteger{
  .flush = kFreshIntegerRows,
  .merge = kIntegerRows,
  .features = NumericFeatures,
};

constexpr Candidates kFloat{
  .flush = kFloatRows,
  .merge = kFloatRows,
  .features = NumericFeatures,
};

constexpr Candidates kText{
  .flush = kFreshTextRows,
  .merge = kTextRows,
  .features = TextFeatures,
  .least_shift = kLeastTextShift,
  .input = TextBytes,
};

constexpr Candidates kCodes{
  .flush = kCodeRows,
  .merge = kCodeRows,
  .features = NumericFeatures,
};

constexpr CodecSet kAlwaysAsked =
  CodecSet{}
    .set(std::to_underlying(COMPRESSION_UNCOMPRESSED))
    .set(std::to_underlying(COMPRESSION_BITPACKING))
    .set(std::to_underlying(COMPRESSION_RLE))
    .set(std::to_underlying(COMPRESSION_COL_DELTA));

constexpr duckdb::CompressionType kNamedOnly[] = {
  COMPRESSION_COL_DELTA,      COMPRESSION_COL_DELTA_LZ4,
  COMPRESSION_COL_DELTA_ZSTD, COMPRESSION_BEST_SPEED,
  COMPRESSION_BEST_SIZE,
};

static_assert([] {
  std::array<bool, kCodecCount> listed{};
  for (const std::span<const Candidate> rows :
       {std::span<const Candidate>{kLightweightRows},
        std::span<const Candidate>{kBoolRows},
        std::span<const Candidate>{kIntegerRows},
        std::span<const Candidate>{kFreshIntegerRows},
        std::span<const Candidate>{kFloatRows}}) {
    for (const auto& row : rows) {
      listed[CodecIndex(row.codec)] = true;
    }
  }
  for (const auto type : kNamedOnly) {
    listed[CodecIndex(type)] = true;
  }
  for (const auto type : kCodecTypes) {
    const bool numeric =
      type != COMPRESSION_AUTO && type != COMPRESSION_EMPTY &&
      type != COMPRESSION_CONSTANT && (!IsText(type) || IsNumeric(type));
    if (listed[CodecIndex(type)] != numeric) {
      return false;
    }
  }
  return true;
}());

bool AlwaysAsked(duckdb::CompressionType type) noexcept {
  return kAlwaysAsked.test(std::to_underlying(type));
}

const Candidates& CandidatesOf(PhysicalType physical) noexcept {
  switch (physical) {
    case PhysicalType::VARCHAR:
      return kText;
    case PhysicalType::FLOAT:
    case PhysicalType::DOUBLE:
      return kFloat;
    case PhysicalType::BOOL:
      return kBool;
    case PhysicalType::INT8:
    case PhysicalType::INT16:
    case PhysicalType::INT32:
    case PhysicalType::INT64:
    case PhysicalType::UINT8:
    case PhysicalType::UINT16:
    case PhysicalType::UINT32:
    case PhysicalType::UINT64:
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
    case PhysicalType::LIST:
      return kInteger;
    default:
      return kLightweight;
  }
}

std::span<const Variant> NamedVariants(
  duckdb::CompressionType type, const ColumnDataCheckpointData& data) noexcept {
  if (data.type.InternalType() != PhysicalType::VARCHAR ||
      data.rows.count == 0) {
    return {};
  }
  switch (type) {
    case COMPRESSION_DICT_LZ4:
    case COMPRESSION_DICT_ZSTD:
    case COMPRESSION_DICT_ZXC:
      return kNamedDictionaryFrames;
    default:
      return {};
  }
}

constexpr size_t kMostCandidates = 16;

struct Asked {
  const Candidate* row;
  const Codec* codec;
};

size_t Variants(const Asked& asked) noexcept {
  return asked.row->variants.empty() ? asked.codec->compression.size()
                                     : asked.row->variants.size();
}

struct Handed {
  const CompressionFunction& function;
  double price;

  double Analyze(ColumnDataCheckpointData& data, double bound) const {
    return price * function.analyze(data, bound / price);
  }

  double Estimate(ColumnDataCheckpointData& data) const {
    return price * function.estimate(data);
  }
};

Handed Hand(const Asked& asked, size_t i, uint8_t level,
            ColumnDataCheckpointData& data) {
  const auto variants = asked.row->variants;
  const auto variant = variants.empty()
                         ? Variant{.function = static_cast<uint8_t>(i)}
                         : variants[i];
  data.option = variant.option;
  data.params.compression_level = variant.level != 0 ? variant.level : level;
  return {asked.codec->compression[variant.function],
          asked.row->price * variant.price};
}

size_t LeastEstimated(const Asked& asked, uint8_t level, size_t held,
                      ColumnDataCheckpointData& data) {
  auto at = held;
  auto least = Hand(asked, held, level, data).Estimate(data);
  for (size_t i = 0; i < Variants(asked); ++i) {
    if (i == held) {
      continue;
    }
    const auto estimate = Hand(asked, i, level, data).Estimate(data);
    if (estimate < least) {
      least = estimate;
      at = i;
    }
  }
  return at;
}

double Analyze(const Asked& asked, uint8_t level, const Candidates& type,
               ColumnDataCheckpointData& data, const Features& features,
               double bound) {
  const auto codec = asked.codec->type;
  auto& hint = data.tuning.hints[CodecIndex(codec)];
  const auto count = Variants(asked);
  const auto now = data.tuning.row_group;
  const auto input = type.input ? type.input(data) : 0;
  const bool every =
    AlwaysAsked(codec) || hint.refreshed == 0 ||
    (type.input ? input >= kMoreInput * hint.input
                : now - hint.refreshed > kOldHint ||
                    features[kStoredWidth] != hint.features[kStoredWidth]);
  const bool estimated = data.contested && count > 1 &&
                         asked.codec->compression.front().estimate != nullptr;
  SDB_ASSERT(hint.variant < count);
  size_t last = hint.variant;
  if (every && estimated) {
    last = LeastEstimated(asked, level, last, data);
  }
  auto best = bound;
  auto smallest = kNoScore;
  hint.variant = static_cast<uint8_t>(last);
  const auto ask = [&](size_t i) {
    const auto score = Hand(asked, i, level, data).Analyze(data, best);
    if (score < smallest) {
      smallest = score;
      hint.variant = static_cast<uint8_t>(i);
    }
    best = std::min(best, score);
  };
  ask(last);
  const bool all = every || (!data.contested && smallest == kNoScore);
  for (size_t i = 0; all && !estimated && i < count; ++i) {
    if (i != last) {
      ask(i);
    }
  }
  hint.features = features;
  hint.score = smallest;
  if (every) {
    hint.refreshed = now;
    hint.input = input;
  }
  return smallest;
}

bool Compress(const Asked& asked, uint8_t level,
              ColumnDataCheckpointData& data) {
  const auto variant = data.tuning.hints[CodecIndex(asked.codec->type)].variant;
  return Hand(asked, variant, level, data)
    .function.compress(*asked.codec, data);
}

void Contest(ColumnDataCheckpointData& data, const Candidates& type) {
  const auto physical = data.type.InternalType();
  data.params.compression_level = 0;
  data.contested = true;
  absl::InlinedVector<Asked, kMostCandidates> candidates;
  bool remembers = false;
  for (const auto& row :
       data.params.tier == WriteTier::Flush ? type.flush : type.merge) {
    if (data.disabled.test(std::to_underlying(row.codec))) {
      continue;
    }
    if (const auto* codec = GetCodec(row.codec, physical)) {
      candidates.emplace_back(&row, codec);
      remembers = remembers || !AlwaysAsked(row.codec);
    }
  }
  auto& hints = data.tuning.hints;
  const auto now = data.tuning.row_group;
  const auto remembered = [&](const Asked& candidate) {
    const auto& hint = hints[CodecIndex(candidate.row->codec)];
    return AlwaysAsked(candidate.row->codec) || hint.forced == 0 ? 0.0
                                                                 : hint.score;
  };
  absl::c_stable_sort(candidates, [&](const Asked& a, const Asked& b) {
    return remembered(a) < remembered(b);
  });
  const auto features =
    remembers && type.features ? type.features(data) : Features{};
  auto best = kNoScore;
  const Asked* winner = nullptr;
  for (const auto& candidate : candidates) {
    auto& hint = hints[CodecIndex(candidate.row->codec)];
    const bool forced =
      AlwaysAsked(candidate.row->codec) || Forgotten(hint, now);
    if (!forced && !Measures(hint, best, features, type.least_shift)) {
      continue;
    }
    const auto score = Analyze(candidate, 0, type, data, features, best);
    if (forced) {
      hint.forced = now;
    }
    if (score < best) {
      best = score;
      winner = &candidate;
      if (best == 0) {
        break;
      }
    }
  }
  if (!winner || !Compress(*winner, 0, data)) {
    CompressUncompressed(data);
  }
}

}  // namespace

bool CompressAs(const Codec& codec, ColumnDataCheckpointData& data) {
  const auto physical = data.type.InternalType();
  const Candidate row{
    .codec = codec.type,
    .variants = NamedVariants(codec.type, data),
  };
  const Asked asked{&row, &codec};
  if (Variants(asked) == 1) {
    return codec.compression.front().compress(codec, data);
  }
  const auto level = data.params.compression_level;
  const auto& type = CandidatesOf(physical);
  const auto features = !AlwaysAsked(codec.type) && type.features
                          ? type.features(data)
                          : Features{};
  if (Analyze(asked, level, type, data, features, kNoScore) == kNoScore) {
    return false;
  }
  return Compress(asked, level, data);
}

void CompressAuto(ColumnDataCheckpointData& data) {
  Contest(data, CandidatesOf(data.type.InternalType()));
}

void CompressAutoCodes(
  std::span<uint32_t> codes,
  absl::FunctionRef<void(duckdb::CompressionType codec, std::string_view bytes)>
    write) {
  SDB_ASSERT(!codes.empty());
  const WriteChunk chunk{
    duckdb::Vector{duckdb::LogicalType::UINTEGER,
                   reinterpret_cast<duckdb::data_ptr_t>(codes.data()),
                   codes.size()},
    codes.size()};
  ColumnTuning column;
  const auto flush = [&](const Codec& codec, duckdb::BaseStatistics, uint64_t,
                         std::string_view bytes, std::string_view) {
    SDB_ASSERT(CodesCodec(codec.type));
    write(codec.type, bytes);
  };
  ColumnDataCheckpointData data{
    .type = chunk.data.GetType(),
    .flush = flush,
    .tuning = column,
    .rows = {{&chunk, 1}, codes.size()},
  };
  ++data.tuning.row_group;
  Contest(data, kCodes);
}

}  // namespace irs::codecs
