////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2023 ArangoDB GmbH, Cologne, Germany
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

#include <algorithm>
#include <array>
#include <duckdb/common/serializer/write_stream.hpp>
#include <optional>
#include <variant>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/norm_reader_impl.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/norm.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/attribute_provider.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs {

template<typename Producer>
class ScoreBoundWriterImpl final : public ScoreBoundWriter {
  using EntryType = typename Producer::Entry;

 public:
  template<typename... Args>
  explicit ScoreBoundWriterImpl(Args&&... args)
    : _producer{std::forward<Args>(args)...} {}

  bool Prepare(const SegmentNorms& norms, const FieldProperties& meta,
               bool has_freq, TrackedAllocator<> alloc) final {
    return _producer.Prepare(norms, meta, has_freq, alloc);
  }

  void Reset() noexcept final {
    for (auto& entry : _levels) {
      entry = {};
    }
  }

  void Update(std::span<const doc_id_t> docs, const uint32_t* freqs) final {
    _producer.Produce(docs, freqs, _levels.front());
  }

  void WriteRoot(duckdb::WriteStream& out) final {
    Producer::Write(_levels.front(), out);
  }

  void Take(size_t level, uint32_t* out) final {
    SDB_ASSERT(level < _levels.size());
    auto& entry = _levels[level];
    if (level + 1 != _levels.size()) {
      _producer.Produce(entry, _levels[level + 1]);
    }
    Producer::Take(entry, out);
    entry = {};
  }

  uint8_t SizeRoot() const noexcept final {
    return Producer::Size(_levels.front());
  }

 private:
  static constexpr size_t kLevels = 3;

  std::array<EntryType, kLevels> _levels{};
  [[no_unique_address]] Producer _producer;
};

enum ScoreBoundTag : uint32_t {
  // What was written?
  kScoreBoundFreq = 1U << 0U,
  kScoreBoundNorm = 1U << 1U,
  // How to Produce best Entry?
  // Produce max freq
  kScoreBoundMaxFreq = 1U << 2U,
  // Produce max freq, min norm, but norm >= freq
  kScoreBoundMinNorm = 1U << 3U,
  // Produce max freq/norm
  kScoreBoundDivNorm = 1U << 4U,
  // Produce best freq, norm for BM25 with specified b -- (0...1)
  kScoreBoundBM25 = 1U << 5U,
  // Produce best freq, norm for BM25 with specified b -- (0...1) and avg_dl
  kScoreBoundAvgDL = 1U << 6U,
};

template<uint32_t Tag>
class FreqNormProducer {
  static_assert((Tag & kScoreBoundFreq) == 0);
  static_assert((Tag & kScoreBoundNorm) == 0);

  static constexpr bool kAvgDL = (Tag & kScoreBoundAvgDL) != 0;
  static constexpr bool kBm25 = kAvgDL || (Tag & kScoreBoundBM25) != 0;
  static constexpr bool kDivNorm = (Tag & kScoreBoundDivNorm) != 0;
  static constexpr bool kMinNorm = (Tag & kScoreBoundMinNorm) != 0;
  static constexpr bool kMaxFreq = kMinNorm || (Tag & kScoreBoundMaxFreq) != 0;

  static constexpr bool kNorm = kBm25 || kDivNorm || kMinNorm != 0;

  static constexpr score_t kMinAvgDL = 1.f;
  static constexpr score_t kMaxAvgDL = 2147483648.f;

  // TODO(mbkkt) For known avg_dl we can precompute (1 - b) * avg_dl
  // For kAvgDL we need to precompute with _avg_dl
  // For kBM25 we need to precompute with kMinAvgDL and kMaxAvgDL
  static IRS_FORCE_INLINE auto CmpBm25(score_t avg_dl, score_t b, uint32_t tf_1,
                                       uint32_t dl_1, uint32_t tf_2,
                                       uint32_t dl_2) noexcept {
    SDB_ASSERT(0.f < b);
    SDB_ASSERT(b < 1.f);
    SDB_ASSERT(0.f < avg_dl);
    SDB_ASSERT(0 < tf_1);
    SDB_ASSERT(0 < dl_1);
    SDB_ASSERT(0 < tf_2);
    SDB_ASSERT(0 < dl_2);
    // idf * tf / (k * (1 - b + b * dl / avg_dl) + tf)
    // 1. idf -- doesn't affect compare
    // tf_1 / (k * (1 - b + b * dl_1 / avg_dl) + tf_1)
    // tf_2 / (k * (1 - b + b * dl_2 / avg_dl) + tf_2)
    // 2. replace division by multiply
    // tf_1 * (k * (1 - b + b * dl_2 / avg_dl) + tf_2)
    // tf_2 * (k * (1 - b + b * dl_1 / avg_dl) + tf_1)
    // 3. simplify
    // tf_1 * k * (1 - b + b * dl_2 / avg_dl) + tf_1 * tf_2
    // tf_2 * k * (1 - b + b * dl_1 / avg_dl) + tf_2 * tf_1
    // 4. remove tf_1 * tf_2 and k
    // tf_1 * (1 - b + b * dl_2 / avg_dl)
    // tf_2 * (1 - b + b * dl_1 / avg_dl)
    // 5. multiply on avg_dl TODO(mbkkt) this step could give worse precision
    const auto x = (1.f - b) * avg_dl;
    const auto lhs = TermCountToScore(tf_1) * (x + b * TermCountToScore(dl_2));
    const auto rhs = TermCountToScore(tf_2) * (x + b * TermCountToScore(dl_1));
    return lhs <=> rhs;
  }

 public:
  struct Entry {
    uint32_t freq{1};
    [[no_unique_address]] utils::Need<kNorm, uint32_t> norm{
      std::numeric_limits<int32_t>::max()};
  };

  IRS_FORCE_INLINE void Produce(const Entry& from, Entry& to) noexcept {
    if constexpr (kBm25) {
      ProduceBM25(from.freq, from.norm, to);
    } else if constexpr (kMaxFreq) {
      to.freq = from.freq > to.freq ? from.freq : to.freq;
      if constexpr (kMinNorm) {
        to.norm = from.norm < to.norm ? from.norm : to.norm;
        to.norm = to.norm < to.freq ? to.freq : to.norm;
      }
    } else if constexpr (kDivNorm) {
      ProduceDivNorm(from.freq, from.norm, to);
    }
  }

  static void Write(Entry entry, duckdb::WriteStream& out) {
    // TODO(mbkkt) Compute difference second time looks unnecessary.
    SDB_ASSERT(entry.freq >= 1);
    out.WriteVarint<uint32_t>(entry.freq);
    if constexpr (kNorm) {
      if (entry.norm != entry.freq) {
        out.WriteVarint<uint32_t>(entry.norm - entry.freq);
      }
    }
  }

  static void Take(Entry entry, uint32_t* out) noexcept {
    out[0] = entry.freq;
    if constexpr (kNorm) {
      out[1] = entry.norm;
    } else {
      out[1] = entry.freq;
    }
  }

  static uint8_t Size(Entry entry) noexcept {
    SDB_ASSERT(entry.freq >= 1);
    size_t size = bytes_io<uint32_t>::vsize(entry.freq);
    if constexpr (kNorm) {
      if (entry.norm != entry.freq) {
        size += bytes_io<uint32_t>::vsize(entry.norm - entry.freq);
      }
    }
    return size;
  }

  explicit FreqNormProducer(score_t b = 0.f) : _b{b} {}

  bool Prepare(const SegmentNorms& norms, const FieldProperties& meta,
               bool has_freq, TrackedAllocator<> alloc) {
    if (!has_freq) [[unlikely]] {
      return false;
    }
    if constexpr (kNorm) {
      _norm_it = nullptr;
      _norm_reader.template emplace<std::monostate>();
      const auto* column = norms.Column(meta.norm);
      if (!column) [[unlikely]] {
        return false;
      }
      if (_norm_arena && _norm_arena->Account() == alloc) {
        _norm_arena->Rewind();
      } else {
        _norm_arena.emplace(alloc.Budget());
      }
      _norm_it =
        &EmplacePersistedNormReader(_norm_reader, *column, *_norm_arena);
      if constexpr (kAvgDL) {
        _avg_dl = _norm_it->GetAvg();
      }
    }
    return true;
  }

  void Produce(std::span<const doc_id_t> docs, const uint32_t* freqs,
               Entry& to) {
    SDB_ASSERT(docs.size() <= doc_limits::kBlockSize);
    if constexpr (kNorm) {
      auto* const norms = _norms.data();
      if (docs.size() == kPostingBlock) {
        _norm_it->GetPostingBlock(
          std::span<const doc_id_t, kPostingBlock>{docs.data(), kPostingBlock},
          std::span<uint32_t, kPostingBlock>{norms, kPostingBlock},
          doc_limits::invalid());
      } else {
        _norm_it->Get(docs, std::span<uint32_t>{norms, docs.size()});
      }
      for (size_t i = 0; i != docs.size(); ++i) {
        SDB_ASSERT(norms[i] != 0);
        if constexpr (kBm25) {
          ProduceBM25(freqs[i], norms[i], to);
        } else if constexpr (kDivNorm) {
          ProduceDivNorm(freqs[i], norms[i], to);
        } else {
          to.freq = std::max(freqs[i], to.freq);
          to.norm = std::max(std::min(norms[i], to.norm), to.freq);
        }
      }
    } else {
      for (size_t i = 0; i != docs.size(); ++i) {
        to.freq = std::max(freqs[i], to.freq);
      }
    }
  }

 private:
  static IRS_FORCE_INLINE void ProduceDivNorm(uint32_t freq, uint32_t norm,
                                              Entry& to) noexcept {
    if (static_cast<uint64_t>(freq) * to.norm >
        static_cast<uint64_t>(to.freq) * norm) {
      to.freq = freq;
      to.norm = norm;
    }
  }

  IRS_FORCE_INLINE void ProduceBM25(uint32_t freq, uint32_t norm,
                                    Entry& to) noexcept {
    if constexpr (kAvgDL) {
      const auto cmp = CmpBm25(_avg_dl, _b, freq, norm, to.freq, to.norm);
      if (cmp <= 0) {
        return;
      }
      to.freq = freq;
      to.norm = norm;
    } else {
      // try to choose best document for any avg_dl
      const auto min = CmpBm25(kMinAvgDL, _b, freq, norm, to.freq, to.norm);
      const auto max = CmpBm25(kMaxAvgDL, _b, freq, norm, to.freq, to.norm);
      if (min <= 0 && max <= 0) {
        return;
      }
      if (min >= 0 && max >= 0) {
        to.freq = freq;
        to.norm = norm;
        return;
      }
      // fallback, create virtual document
      to.freq = freq > to.freq ? freq : to.freq;
      to.norm = norm < to.norm ? norm : to.norm;
      to.norm = to.norm < to.freq ? to.freq : to.norm;
    }
  }

  [[no_unique_address]]
  utils::Need<kNorm, std::optional<MemoryArena>> _norm_arena;
  [[no_unique_address]]
  utils::Need<kNorm, PersistedNormReaders> _norm_reader;
  [[no_unique_address]] utils::Need<kNorm, NormReader*> _norm_it{};
  [[no_unique_address]]
  utils::Need<kNorm, std::array<uint32_t, doc_limits::kBlockSize>> _norms;
  [[no_unique_address]] utils::Need<kBm25, score_t> _b;
  [[no_unique_address]] utils::Need<kAvgDL, score_t> _avg_dl;
};

template<uint32_t Tag>
using FreqNormWriter = ScoreBoundWriterImpl<FreqNormProducer<Tag>>;

template<uint32_t Tag>
class FreqNormSource final : public ScoreBoundSource {
  static_assert((Tag & kScoreBoundMaxFreq) == 0);
  static_assert((Tag & kScoreBoundMinNorm) == 0);
  static_assert((Tag & kScoreBoundDivNorm) == 0);
  static_assert((Tag & kScoreBoundBM25) == 0);
  static_assert((Tag & kScoreBoundAvgDL) == 0);
  static_assert((Tag & kScoreBoundFreq) != 0);

  static constexpr bool kNorm = (Tag & kScoreBoundNorm) != 0;

 public:
  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    if (irs::Type<FreqBlockAttr>::id() == type) {
      return &_freq_block;
    }
    if constexpr (kNorm) {
      if (irs::Type<Norm>::id() == type) {
        return &_norm;
      }
    }
    return nullptr;
  }

  void Read(bytes_view bytes) final {
    const auto* p = bytes.data();
    _freq = vread<uint32_t>(p);
    // We need to always try to read norm, because we have compatibility
    // between BM25 in the index and TFIDF in the query
    [[maybe_unused]] auto norm = _freq;
    SDB_ASSERT(p <= bytes.data() + bytes.size());
    if (p != bytes.data() + bytes.size()) {
      norm += vread<uint32_t>(p);
    }
    if constexpr (kNorm) {
      _norm.value = norm;
    }
  }

  void Set(uint32_t freq, uint32_t norm) final {
    _freq = freq;
    if constexpr (kNorm) {
      _norm.value = norm;
    }
  }

 private:
  uint32_t _freq = 0;
  FreqBlockAttr _freq_block{.value = &_freq};
  [[no_unique_address]] utils::Need<kNorm, Norm> _norm;
};

}  // namespace irs
