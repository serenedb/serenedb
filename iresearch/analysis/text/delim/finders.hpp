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

#include <absl/algorithm/container.h>
#include <re2/byte_set_finder.h>
#include <re2/multi_literal_finder.h>

#include <algorithm>
#include <array>
#include <bit>
#include <concepts>
#include <cstring>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/byte_set.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::analysis::delim {

inline constexpr size_t kLongNeedleThreshold = 8;

inline ByteSet FirstBytes(const containers::TrackedStrings& delimiters) {
  ByteSet set;
  for (const auto& d : delimiters) {
    SDB_ASSERT(d.GetSize() != 0);
    set.Add(d.AsBytesView().front());
  }
  return set;
}

struct NoDelimFinder {
  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view, OnDelim&&) const noexcept {}
};

struct OneCharFinder {
  byte_type delim;

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    classify::DrainClassified(
      data.data(), data.size(), true,
      [&](const byte_type* block)
        IRS_FORCE_INLINE { return classify::ClassifyEqBlock(block, delim); },
      [&](byte_type c) IRS_FORCE_INLINE { return c == delim; },
      [&](size_t pos) IRS_FORCE_INLINE { on_delim(pos, size_t{1}); });
  }
};

struct ManyCharsFinder {
  static constexpr size_t kMaxBlockDelims = 8;

  explicit ManyCharsFinder(const ByteSet& set) : bytes{set} {
    for (int b = 0; b < 256; ++b) {
      if (!set.Contains(static_cast<byte_type>(b))) {
        continue;
      }
      if (ndelims < kMaxBlockDelims) {
        delims[ndelims] = static_cast<byte_type>(b);
      }
      ++ndelims;
    }
    nibbled = !Compared() && nibbles.Build(set.words.data());
  }

  bool Compared() const noexcept { return ndelims <= kMaxBlockDelims; }

  bool Blockable() const noexcept { return Compared() || nibbled; }

  IRS_FORCE_INLINE uint32_t Classify(const byte_type* block) const noexcept {
    if (Compared()) {
      return classify::ClassifyAnyEqBlock(block, {delims.data(), ndelims});
    }
    return nibbles.Classify32(reinterpret_cast<const char*>(block));
  }

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    classify::DrainClassified(
      data.data(), data.size(), Blockable(),
      [&](const byte_type* block) IRS_FORCE_INLINE { return Classify(block); },
      [&](byte_type c) IRS_FORCE_INLINE { return bytes.Contains(c); },
      [&](size_t pos) IRS_FORCE_INLINE { on_delim(pos, size_t{1}); });
  }

  ByteSet bytes;
  re2::ByteSetFinder nibbles;
  bool nibbled = false;
  std::array<byte_type, kMaxBlockDelims> delims{};
  size_t ndelims = 0;
};

struct ByteRangesFinder {
  static constexpr size_t kMaxBlockRanges = 8;

  explicit ByteRangesFinder(const ByteSet& set)
    : bytes{set}, nibbled{nibbles.Build(set.words.data())} {
    int prev = -2;
    for (int b = 0; b < 256; ++b) {
      if (!set.Contains(static_cast<byte_type>(b))) {
        continue;
      }
      if (b == prev + 1) {
        if (nranges <= kMaxBlockRanges) {
          ++ranges[nranges - 1].span;
        }
      } else {
        if (nranges < kMaxBlockRanges) {
          ranges[nranges] = {static_cast<byte_type>(b), 0};
        }
        ++nranges;
      }
      prev = b;
    }
  }

  bool Ranged() const noexcept { return nranges <= kMaxBlockRanges; }

  bool Blockable() const noexcept { return Ranged() || nibbled; }

  IRS_FORCE_INLINE uint32_t Classify(const byte_type* block) const noexcept {
    if (Ranged()) {
      return classify::ClassifyAnyInRangeBlock(block, {ranges.data(), nranges});
    }
    return nibbles.Classify32(reinterpret_cast<const char*>(block));
  }

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    classify::DrainClassified(
      data.data(), data.size(), Blockable(),
      [&](const byte_type* block) IRS_FORCE_INLINE { return Classify(block); },
      [&](byte_type c) IRS_FORCE_INLINE { return bytes.Contains(c); },
      [&](size_t pos) IRS_FORCE_INLINE { on_delim(pos, size_t{1}); });
  }

  ByteSet bytes;
  re2::ByteSetFinder nibbles;
  bool nibbled;
  std::array<classify::ByteRange, kMaxBlockRanges> ranges{};
  size_t nranges = 0;
};

IRS_FORCE_INLINE inline bool BytesEqual(const byte_type* a, const byte_type* b,
                                        size_t n) {
  for (size_t i = 0; i < n; ++i) {
    if (a[i] != b[i]) {
      return false;
    }
  }
  return true;
}

template<typename OnDelim>
IRS_NO_INLINE size_t FindSparse(bytes_view data, bytes_view needle, size_t from,
                                size_t since, OnDelim& on_delim) {
  for (;;) {
    const size_t hit = data.find(needle, from);
    if (hit == bytes_view::npos) {
      return hit;
    }
    on_delim(hit, needle.size());
    const size_t end = hit + needle.size();
    if (hit - since < classify::kClassifyBlock) {
      return end;
    }
    from = since = end;
  }
}

template<bool SparseFind, typename Verify, typename OnDelim>
IRS_FORCE_INLINE void ForEachFirstLastMatch(bytes_view data, bytes_view needle,
                                            Verify&& verify,
                                            OnDelim&& on_delim) {
  const auto* p = data.data();
  const size_t size = data.size();
  const size_t n = needle.size();
  if (size < n) {
    return;
  }
  const auto first = needle.front();
  const auto last = needle.back();
  const size_t last_start = size - n;
  size_t pos = 0;
  if (last_start + 1 >= classify::kClassifyBlock) {
    for (;;) {
      const size_t base =
        std::min(pos, last_start + 1 - classify::kClassifyBlock);
      const uint32_t firsts = classify::ClassifyEqBlock(p + base, first) &
                              (~uint32_t{0} << (pos - base));
      if constexpr (SparseFind) {
        if (firsts == 0) {
          pos = FindSparse(data, needle, base + classify::kClassifyBlock, pos,
                           on_delim);
          if (pos > last_start) {
            return;
          }
          continue;
        }
      }
      size_t next = base + classify::kClassifyBlock;
      auto mask = firsts & classify::ClassifyEqBlock(p + base + n - 1, last);
      while (mask != 0) {
        const size_t at = base + std::countr_zero(mask);
        if (!verify(at)) {
          mask &= mask - 1;
          continue;
        }
        on_delim(at, n);
        const size_t end = at + n;
        if (end >= next) {
          next = end;
          break;
        }
        mask &= ~uint32_t{0} << (end - base);
      }
      if (next > last_start) {
        return;
      }
      pos = next;
    }
  }
  while (pos <= last_start) {
    if (p[pos] == first && p[pos + n - 1] == last && verify(pos)) {
      on_delim(pos, n);
      pos += n;
      continue;
    }
    ++pos;
  }
}

struct OneStringFinder {
  uint64_t prefix = 0;
  uint64_t mask = 0;
  uint8_t length = 0;

  explicit OneStringFinder(bytes_view delimiter)
    : length{static_cast<uint8_t>(delimiter.size())} {
    SDB_ASSERT(delimiter.size() >= 2 &&
               delimiter.size() <= kLongNeedleThreshold);
    std::memcpy(&prefix, delimiter.data(), delimiter.size());
    mask = ~uint64_t{0} >> (8 * (sizeof(uint64_t) - delimiter.size()));
  }

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    const auto* p = data.data();
    const size_t size = data.size();
    const bytes_view delim{reinterpret_cast<const byte_type*>(&prefix), length};
    ForEachFirstLastMatch<true>(
      data, delim,
      [&](size_t at) IRS_FORCE_INLINE {
        if (at + sizeof(uint64_t) <= size) {
          uint64_t window;
          std::memcpy(&window, p + at, sizeof window);
          return ((window ^ prefix) & mask) == 0;
        }
        return BytesEqual(p + at, delim.data(), delim.size());
      },
      on_delim);
  }
};

struct OneLongStringFinder {
  containers::OwnedString delimiter;

  explicit OneLongStringFinder(containers::OwnedString&& delimiter)
    : delimiter{std::move(delimiter)} {
    SDB_ASSERT(this->delimiter.size() > kLongNeedleThreshold);
  }

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    const auto* p = data.data();
    const auto delim = ViewCast<byte_type>(delimiter.View());
    const size_t n = delim.size();
    ForEachFirstLastMatch<false>(
      data, delim,
      [&](size_t at) IRS_FORCE_INLINE {
        return std::memcmp(p + at + 1, delim.data() + 1, n - 2) == 0;
      },
      on_delim);
  }
};

struct MultiStringFinder {
  static constexpr size_t kPrefix = sizeof(uint64_t);

  explicit MultiStringFinder(containers::TrackedStrings&& delimiters)
    : prefixes{delimiters.get_allocator()},
      masks{delimiters.get_allocator()},
      sizes{delimiters.get_allocator()},
      delims{std::move(delimiters)},
      first{FirstBytes(delims)} {
    prefixes.reserve(delims.size());
    masks.reserve(delims.size());
    sizes.reserve(delims.size());
    for (const auto& delim : delims) {
      const auto d = delim.AsBytesView();
      const size_t head = std::min(d.size(), kPrefix);
      std::array<byte_type, kPrefix> ones{};
      std::fill_n(ones.begin(), head, byte_type{0xFF});
      uint64_t prefix = 0;
      uint64_t mask = 0;
      std::memcpy(&prefix, d.data(), head);
      std::memcpy(&mask, ones.data(), kPrefix);
      prefixes.push_back(prefix);
      masks.push_back(mask);
      sizes.push_back(static_cast<uint32_t>(d.size()));
    }
  }

  IRS_FORCE_INLINE size_t MatchAt(const byte_type* tail, size_t n) const {
    if (n < kPrefix) [[unlikely]] {
      for (size_t j = 0; j < delims.size(); ++j) {
        if (sizes[j] <= n &&
            BytesEqual(tail, delims[j].AsBytesView().data(), sizes[j])) {
          return sizes[j];
        }
      }
      return 0;
    }
    uint64_t t8;
    std::memcpy(&t8, tail, kPrefix);
    for (size_t j = 0; j < delims.size(); ++j) {
      if (((t8 ^ prefixes[j]) & masks[j]) != 0) {
        continue;
      }
      const size_t size = sizes[j];
      if (size <= kPrefix) {
        return size;
      }
      if (size <= n &&
          BytesEqual(tail + kPrefix, delims[j].AsBytesView().data() + kPrefix,
                     size - kPrefix)) {
        return size;
      }
    }
    return 0;
  }

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    ForEachDelimUntil<0>(data.data(), data.size(), on_delim,
                         [](size_t) IRS_FORCE_INLINE {});
  }

  template<size_t kMisses, typename OnDelim, typename OnMisses>
  IRS_FORCE_INLINE void ForEachDelimUntil(const byte_type* p, size_t size,
                                          OnDelim& on_delim,
                                          OnMisses&& on_misses) const {
    size_t pos = 0;
    if (first.Blockable() && size >= classify::kClassifyBlock) {
      [[maybe_unused]] size_t misses = 0;
      for (;;) {
        const size_t base = std::min(pos, size - classify::kClassifyBlock);
        auto mask = first.Classify(p + base) & (~uint32_t{0} << (pos - base));
        size_t next = base + classify::kClassifyBlock;
        while (mask != 0) {
          const size_t at = base + std::countr_zero(mask);
          const size_t skip = MatchAt(p + at, size - at);
          if (skip == 0) {
            if constexpr (kMisses != 0) {
              if (++misses == kMisses) {
                on_misses(at + 1);
                return;
              }
            }
            mask &= mask - 1;
            continue;
          }
          on_delim(at, skip);
          const size_t end = at + skip;
          if (end >= next) {
            next = end;
            break;
          }
          mask &= ~uint32_t{0} << (end - base);
        }
        if (next >= size) {
          return;
        }
        pos = next;
      }
    }
    while (pos < size) {
      const size_t skip =
        first.bytes.Contains(p[pos]) ? MatchAt(p + pos, size - pos) : 0;
      if (skip == 0) {
        ++pos;
        continue;
      }
      on_delim(pos, skip);
      pos += skip;
    }
  }

  TrackedVector<uint64_t> prefixes;
  TrackedVector<uint64_t> masks;
  TrackedVector<uint32_t> sizes;
  containers::TrackedStrings delims;
  ManyCharsFinder first;
};

struct FingerprintedStringFinder {
  static constexpr size_t kMissesToFingerprint = 2;

  template<typename OnDelim>
  IRS_FORCE_INLINE void ForEachDelim(bytes_view data,
                                     OnDelim&& on_delim) const {
    const auto* p = data.data();
    const size_t size = data.size();
    strings.ForEachDelimUntil<kMissesToFingerprint>(
      p, size, on_delim, [&](size_t pos) IRS_FORCE_INLINE {
        const auto* begin = reinterpret_cast<const char*>(p);
        Fingerprint().ForEachCandidate(
          begin + pos, begin + size,
          [&](const char* candidate) IRS_FORCE_INLINE {
            const auto at = static_cast<size_t>(candidate - begin);
            const size_t skip = strings.MatchAt(p + at, size - at);
            if (skip == 0) {
              return candidate + 1;
            }
            on_delim(at, skip);
            return candidate + skip;
          });
      });
  }

  const re2::MultiLiteralFinder& Fingerprint() const {
    if (!finder) [[unlikely]] {
      BuildFingerprint();
    }
    return *finder;
  }

  IRS_NO_INLINE void BuildFingerprint() const {
    finder.emplace().Build(strings.delims.size(), [&](size_t i) {
      return strings.delims[i].AsView();
    });
  }

  MultiStringFinder strings;
  mutable std::optional<re2::MultiLiteralFinder> finder{};
};

using DelimitersFinder =
  std::variant<NoDelimFinder, OneCharFinder, ManyCharsFinder, OneStringFinder,
               OneLongStringFinder, MultiStringFinder,
               FingerprintedStringFinder>;

using PatternFinder =
  std::variant<std::monostate, OneCharFinder, ManyCharsFinder, ByteRangesFinder,
               OneStringFinder, OneLongStringFinder, MultiStringFinder,
               FingerprintedStringFinder>;

template<typename Target>
Target FinderFor(containers::OwnedString&& delimiter) {
  const auto bytes = ViewCast<byte_type>(delimiter.View());
  if (bytes.size() == 1) {
    return OneCharFinder{bytes.front()};
  }
  if (bytes.size() > kLongNeedleThreshold) {
    return OneLongStringFinder{std::move(delimiter)};
  }
  return OneStringFinder{bytes};
}

inline PatternFinder FinderFor(const ByteSet& set) {
  ManyCharsFinder chars{set};
  if (chars.ndelims == 0) {
    return {};
  }
  if (chars.ndelims == 1) {
    return OneCharFinder{chars.delims.front()};
  }
  if (!chars.Compared()) {
    return ByteRangesFinder{set};
  }
  return chars;
}

template<typename Target, typename Delimiters>
  requires std::same_as<std::remove_cvref_t<Delimiters>,
                        containers::TrackedStrings>
Target FinderFor(Delimiters&& delimiters) {
  SDB_ASSERT(!delimiters.empty());
  if (absl::c_all_of(delimiters,
                     [](const auto& delim) { return delim.GetSize() == 1; })) {
    if (delimiters.size() == 1) {
      return OneCharFinder{delimiters[0].AsBytesView().front()};
    }
    return ManyCharsFinder{FirstBytes(delimiters)};
  }
  if (delimiters.size() == 1) {
    if constexpr (std::is_lvalue_reference_v<Delimiters>) {
      return FinderFor<Target>(containers::OwnedString{
        delimiters.get_allocator(), delimiters[0].AsView()});
    } else {
      return FinderFor<Target>(delimiters.Take(0));
    }
  }
  MultiStringFinder strings{
    containers::TrackedStrings{std::forward<Delimiters>(delimiters)}};
  if (strings.delims.size() <= re2::MultiLiteralFinder::kMaxLiterals &&
      absl::c_all_of(strings.delims,
                     [](const auto& delim) { return delim.GetSize() > 1; })) {
    return FingerprintedStringFinder{std::move(strings)};
  }
  return strings;
}

}  // namespace irs::analysis::delim
