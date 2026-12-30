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

#include <absl/base/optimization.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/index/docs_mask/base.hpp"
#include "iresearch/index/docs_mask/chunks.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/docs_mask/kernels.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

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

ABSL_CACHELINE_ALIGNED inline constexpr uint64_t kNoWords[kChunkWords] = {};

}  // namespace docs_mask

template<MaskKind K>
  requires(docs_mask::Plural(K) == MaskKind::Bitsets)
class DocsMask<K> final : public docs_mask::Chunked<DocsMask<K>, K> {
  using Base = docs_mask::Chunked<DocsMask<K>, K>;
  using Base::_layout;

  static constexpr uint32_t kEnd = doc_limits::kEOF;

  template<typename P, typename Make>
  friend decltype(auto) ResolveDocsMask(const DocumentMask* mask, Make&& make,
                                        bool single);
  friend DocsMask<MaskKind::Mixed> MakeGenericDocsMask(
    const DocumentMask* mask) noexcept;

 public:
  static constexpr MaskKind kKind = K;

  using Base::Remove;

  IRS_FORCE_INLINE bool Test(doc_id_t doc) noexcept {
    if (Offset(doc) >= _limit) [[unlikely]] {
      Rebase(doc);
    }
    return Bit(_words, Offset(doc));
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
    const uint32_t offset = doc - begin;
    const auto chunk = offset >> docs_mask::kChunkShift;
    if (chunk >= _layout.Count()) [[unlikely]] {
      return doc < begin ? begin : doc_limits::kEOF;
    }
    const auto low = offset & docs_mask::kChunkLow;
    const auto rest = _layout.At(chunk).Words()[low / 64] & HeadMask(low);
    const uint32_t found = doc - low % 64 + std::countr_zero(rest);
    return std::min(found, kEnd);
  }

  IRS_FORCE_INLINE doc_id_t NextLive(doc_id_t doc) const noexcept {
    const uint32_t begin = _layout.Begin();
    uint32_t at = doc;
    while (at < kEnd) {
      const auto offset = at - begin;
      if (at < begin || (offset >> docs_mask::kChunkShift) >= _layout.Count()) {
        return at;
      }
      const auto low = offset & docs_mask::kChunkLow;
      const auto live =
        _layout.At(offset >> docs_mask::kChunkShift).NextUnset(low);
      at += live - low;
      if (live != docs_mask::kChunkDocs) {
        return std::min(at, kEnd);
      }
    }
    return doc_limits::kEOF;
  }

  void Remove(doc_id_t min, doc_id_t max,
              uint64_t* IRS_RESTRICT words) noexcept {
    this->ClearMasked(min, max, words);
  }

 private:
  explicit DocsMask(const DocumentMask* mask) noexcept : Base{mask} {
    Rebase(doc_limits::kMin);
  }

  IRS_FORCE_INLINE static bool Bit(const uint64_t* words,
                                   uint32_t offset) noexcept {
    return ((words[offset / 64] >> (offset % 64)) & 1) != 0;
  }

  IRS_FORCE_INLINE uint32_t Offset(doc_id_t doc) const noexcept {
    return doc - _base;
  }

  IRS_FORCE_INLINE bool PinBlock(doc_id_t first, doc_id_t last) noexcept {
    if (Offset(first) >= _limit) {
      Rebase(first);
    }
    return Offset(last) < _limit;
  }

  IRS_NO_INLINE void Rebase(doc_id_t doc) noexcept {
    _base = doc & ~docs_mask::kChunkLow;
    _limit = docs_mask::kChunkDocs;
    const auto begin = _layout.Begin();
    const uint32_t offset = doc - begin;
    const auto chunk = offset >> docs_mask::kChunkShift;
    _words = doc >= begin && chunk < _layout.Count() ? _layout.At(chunk).Words()
                                                     : docs_mask::kNoWords;
  }

  doc_id_t _base = 0;
  uint32_t _limit = 0;
  const uint64_t* _words = docs_mask::kNoWords;
};

extern template class DocsMaskBase<DocsMask<MaskKind::Bitsets>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Bitsets>,
                                         MaskKind::Bitsets>;
extern template class DocsMask<MaskKind::Bitsets>;
extern template class DocsMaskBase<DocsMask<MaskKind::Arrays>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Arrays>,
                                         MaskKind::Arrays>;
extern template class DocsMask<MaskKind::Arrays>;
extern template class DocsMaskBase<DocsMask<MaskKind::Runs>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Runs>,
                                         MaskKind::Runs>;
extern template class DocsMask<MaskKind::Runs>;
extern template class DocsMaskBase<DocsMask<MaskKind::Mixed>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Mixed>,
                                         MaskKind::Mixed>;
extern template class DocsMask<MaskKind::Mixed>;
extern template class DocsMaskBase<DocsMask<MaskKind::Bitset>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Bitset>,
                                         MaskKind::Bitset>;
extern template class DocsMask<MaskKind::Bitset>;
extern template class DocsMaskBase<DocsMask<MaskKind::Array>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Array>,
                                         MaskKind::Array>;
extern template class DocsMask<MaskKind::Array>;
extern template class DocsMaskBase<DocsMask<MaskKind::Run>>;
extern template class docs_mask::Chunked<DocsMask<MaskKind::Run>,
                                         MaskKind::Run>;
extern template class DocsMask<MaskKind::Run>;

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
