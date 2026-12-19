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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/index/docs_mask/base.hpp"
#include "iresearch/index/docs_mask/chunks.hpp"
#include "iresearch/index/docs_mask/kernels.hpp"
#include "iresearch/index/document_mask.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct DocsMaskOf {
  const DocumentMask* mask = nullptr;
  bool single = true;
};

struct DocsMaskAxis : EnumAxis<MaskKind> {
  static MaskKind Of(const DocsMaskOf& of) noexcept {
    if (of.mask == nullptr || of.mask->Empty()) {
      return MaskKind::Runs;
    }
    return of.single ? of.mask->Kind() : docs_mask::Plural(of.mask->Kind());
  }

  template<typename F>
  IRS_FORCE_INLINE static decltype(auto) Dispatch(MaskKind kind, F&& f) {
    switch (kind) {
      case MaskKind::Bitsets:
        return f.template operator()<MaskKind::Bitsets>();
      case MaskKind::Arrays:
        return f.template operator()<MaskKind::Arrays>();
      case MaskKind::Runs:
        return f.template operator()<MaskKind::Runs>();
      case MaskKind::Bitset:
        return f.template operator()<MaskKind::Bitset>();
      case MaskKind::Array:
        return f.template operator()<MaskKind::Array>();
      case MaskKind::Run:
        return f.template operator()<MaskKind::Run>();
      case MaskKind::Mixed:
        break;
    }
    return f.template operator()<MaskKind::Mixed>();
  }
};

template<>
struct AxisFor<DocsMaskOf> {
  using Type = DocsMaskAxis;
};

template<typename P = NoPins, typename Make>
decltype(auto) ResolveDocsMask(const DocumentMask* mask, Make&& make,
                               bool single = true);

inline DocsMask<MaskKind::Mixed> MakeGenericDocsMask(
  const DocumentMask* mask) noexcept;

template<MaskKind K>
class DocsMask final : public docs_mask::Chunked<DocsMask<K>, K> {
  using Base = docs_mask::Chunked<DocsMask<K>, K>;

  template<typename P, typename Make>
  friend decltype(auto) ResolveDocsMask(const DocumentMask* mask, Make&& make,
                                        bool single);
  friend DocsMask<MaskKind::Mixed> MakeGenericDocsMask(
    const DocumentMask* mask) noexcept;

 public:
  static constexpr MaskKind kKind = K;

  uint32_t FilterBlock(doc_id_t* IRS_RESTRICT docs,
                       score_t* IRS_RESTRICT scores, uint32_t len) noexcept {
    if (len == 0) {
      return 0;
    }
    auto span = this->NextSpan(docs[0]);
    if (span.first > docs[len - 1]) {
      return len;
    }
    uint32_t kept = 0;
    for (uint32_t i = 0; i != len; ++i) {
      const auto doc = docs[i];
      if (doc >= span.last) {
        span = this->NextSpan(doc);
      }
      docs[kept] = doc;
      scores[kept] = scores[i];
      kept += static_cast<uint32_t>(doc < span.first);
    }
    return kept;
  }

  uint32_t CountMasked(const doc_id_t* IRS_RESTRICT docs,
                       uint32_t len) noexcept {
    if (len == 0) {
      return 0;
    }
    auto span = this->NextSpan(docs[0]);
    if (span.first > docs[len - 1]) {
      return 0;
    }
    uint32_t masked = 0;
    for (uint32_t i = 0; i != len; ++i) {
      const auto doc = docs[i];
      if (doc >= span.last) {
        span = this->NextSpan(doc);
      }
      masked += static_cast<uint32_t>(doc >= span.first);
    }
    return masked;
  }

 private:
  explicit DocsMask(const DocumentMask* mask) noexcept : Base{mask} {}
};

namespace docs_mask {

alignas(64) inline constexpr uint64_t kNoWords[kChunkWords] = {};

}  // namespace docs_mask

template<MaskKind K>
  requires(docs_mask::Plural(K) == MaskKind::Bitsets)
class DocsMask<K> final : public docs_mask::Chunked<DocsMask<K>, K> {
  using Base = docs_mask::Chunked<DocsMask<K>, K>;
  using Base::_layout;

  template<typename P, typename Make>
  friend decltype(auto) ResolveDocsMask(const DocumentMask* mask, Make&& make,
                                        bool single);
  friend DocsMask<MaskKind::Mixed> MakeGenericDocsMask(
    const DocumentMask* mask) noexcept;

 public:
  static constexpr MaskKind kKind = K;

  using Base::Remove;

  IRS_FORCE_INLINE bool Test(doc_id_t doc) noexcept {
    doc_id_t offset = doc - _base;
    if (offset >= _limit) [[unlikely]] {
      Rebase(doc);
      offset = doc - _base;
    }
    return Bit(_words, offset);
  }

  IRS_NO_INLINE uint32_t FilterBlock(doc_id_t* IRS_RESTRICT docs,
                                     score_t* IRS_RESTRICT scores,
                                     uint32_t len) noexcept {
    if (len == 0) {
      return 0;
    }
    uint32_t kept = 0;
    if (PinBlock(docs[0], docs[len - 1])) {
      const auto* words = _words;
      const auto base = _base;
      // The loop body fits one 64-byte uop cache window only when aligned;
      // straddling two windows measured ~15% slower.
      [[clang::code_align(64)]] for (uint32_t i = 0; i != len; ++i) {
        const auto doc = docs[i];
        docs[kept] = doc;
        scores[kept] = scores[i];
        kept += static_cast<uint32_t>(!Bit(words, doc - base));
      }
    } else {
      for (uint32_t i = 0; i != len; ++i) {
        const auto doc = docs[i];
        docs[kept] = doc;
        scores[kept] = scores[i];
        kept += static_cast<uint32_t>(!Test(doc));
      }
    }
    return kept;
  }

  IRS_NO_INLINE uint32_t CountMasked(const doc_id_t* IRS_RESTRICT docs,
                                     uint32_t len) noexcept {
    if (len == 0) {
      return 0;
    }
    uint32_t masked = 0;
    if (PinBlock(docs[0], docs[len - 1])) {
      const auto* words = _words;
      const auto base = _base;
      // The loop body fits one 64-byte uop cache window only when aligned;
      // straddling two windows measured ~15% slower.
      [[clang::code_align(64)]] for (uint32_t i = 0; i != len; ++i) {
        masked += static_cast<uint32_t>(Bit(words, docs[i] - base));
      }
    } else {
      for (uint32_t i = 0; i != len; ++i) {
        masked += static_cast<uint32_t>(Test(docs[i]));
      }
    }
    return masked;
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t doc) const noexcept {
    const auto begin = _layout.Begin();
    const doc_id_t offset = doc - begin;
    const auto chunk = offset >> docs_mask::kChunkShift;
    if (chunk >= _layout.Count()) [[unlikely]] {
      return doc < begin ? begin : doc_limits::eof();
    }
    const auto low = offset & docs_mask::kChunkLow;
    const auto rest = _layout.At(chunk).Words()[low / 64] & HeadMask(low);
    const auto found =
      uint64_t{doc} - low % 64 + static_cast<uint64_t>(std::countr_zero(rest));
    return static_cast<doc_id_t>(std::min<uint64_t>(found, doc_limits::eof()));
  }

  IRS_FORCE_INLINE doc_id_t NextLive(doc_id_t doc) const noexcept {
    const auto begin = _layout.Begin();
    uint64_t at = doc;
    while (at < doc_limits::eof()) {
      const auto offset = at - begin;
      if (at < begin || (offset >> docs_mask::kChunkShift) >= _layout.Count()) {
        return static_cast<doc_id_t>(at);
      }
      const auto low = static_cast<uint32_t>(offset & docs_mask::kChunkLow);
      const auto live =
        _layout.At(static_cast<uint32_t>(offset >> docs_mask::kChunkShift))
          .NextUnset(low);
      at += live - low;
      if (live != docs_mask::kChunkDocs) {
        return at < doc_limits::eof() ? static_cast<doc_id_t>(at)
                                      : doc_limits::eof();
      }
    }
    return doc_limits::eof();
  }

  void Remove(doc_id_t min, doc_id_t max,
              uint64_t* IRS_RESTRICT words) noexcept {
    this->template Apply<true>(min, max, words);
  }

 private:
  explicit DocsMask(const DocumentMask* mask) noexcept : Base{mask} {
    Rebase(doc_limits::min());
  }

  IRS_FORCE_INLINE static bool Bit(const uint64_t* words,
                                   doc_id_t offset) noexcept {
    return ((words[offset / 64] >> (offset % 64)) & 1) != 0;
  }

  IRS_FORCE_INLINE bool PinBlock(doc_id_t first, doc_id_t last) noexcept {
    if (first - _base >= _limit) {
      Rebase(first);
    }
    return last - _base < _limit;
  }

  IRS_NO_INLINE void Rebase(doc_id_t doc) noexcept {
    _base = doc & ~docs_mask::kChunkLow;
    _limit = static_cast<doc_id_t>(docs_mask::kChunkDocs);
    const auto begin = _layout.Begin();
    const doc_id_t offset = doc - begin;
    const auto chunk = offset >> docs_mask::kChunkShift;
    _words = doc >= begin && chunk < _layout.Count() ? _layout.At(chunk).Words()
                                                     : docs_mask::kNoWords;
  }

  doc_id_t _base = 0;
  doc_id_t _limit = 0;
  const uint64_t* _words = docs_mask::kNoWords;
};

using GenericDocsMask = DocsMask<MaskKind::Mixed>;

template<typename P, typename Make>
decltype(auto) ResolveDocsMask(const DocumentMask* mask, Make&& make,
                               bool single) {
  const auto* live = mask == nullptr || mask->Empty() ? nullptr : mask;
  return ResolveKey<DocsMaskAxis, P>(
    DocsMaskOf{mask, single},
    [&]<MaskKind K> -> decltype(auto) { return make(DocsMask<K>{live}); });
}

template<typename P = NoPins, typename Make>
decltype(auto) ResolveDocsMask(const SegmentView& segment, Make&& make) {
  return ResolveDocsMask<P>(segment.Deleted(), std::forward<Make>(make));
}

inline GenericDocsMask MakeGenericDocsMask(const DocumentMask* mask) noexcept {
  return GenericDocsMask{mask};
}

inline GenericDocsMask MakeGenericDocsMask(
  const SegmentView& segment) noexcept {
  return MakeGenericDocsMask(segment.Deleted());
}

inline doc_id_t LiveEnd(const SegmentView& segment) noexcept {
  return static_cast<doc_id_t>(doc_limits::min() + segment.Docs());
}

template<typename Visit>
void VisitLive(GenericDocsMask& mask, doc_id_t begin, doc_id_t end,
               Visit&& visit) {
  SlackBuf<uint32_t, detail::kWindowDocs, doc_limits::kDocsSlack> live;
  for (auto window = begin; window < end;) {
    const auto count = std::min<doc_id_t>(end - window, detail::kWindowDocs);
    const auto alive = mask.FillLive(window, count, live.data());
    visit(window, std::span<const uint32_t>{live.data(), alive});
    window += count;
  }
}

}  // namespace irs
