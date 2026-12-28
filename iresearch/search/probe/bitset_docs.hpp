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

#include <algorithm>
#include <bit>
#include <memory>
#include <utility>

#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::probe {

class BitsetDocs {
 public:
  static constexpr auto kBits = detail::BitsetStorage::kBits;

  explicit BitsetDocs(std::shared_ptr<const detail::BitsetStorage> set)
    : _set{std::move(set)},
      _words{_set->Words()},
      _windows{detail::gFoldReach.span != 0 ? _set->FilledWindows() : nullptr},
      _count{_windows ? _windows->used : _set->WordCount()},
      _plain{_windows ? 0 : _count} {}

  const uint64_t* Words() const noexcept { return _words; }

  uint32_t WordCount() const noexcept { return _count; }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    if (target / kBits < _plain) [[likely]] {
      return ProbeWord(target);
    }
    if (_from <= target && target < _next) {
      return _next;
    }
    _from = target;
    return _next = ProbeWindows(target);
  }

  IRS_FORCE_INLINE bool Test(doc_id_t doc) const noexcept {
    const auto word = doc / kBits;
    if (word >= _count) [[unlikely]] {
      return false;
    }
    return CheckBit(_words[word], doc % kBits);
  }

 private:
  IRS_FORCE_INLINE doc_id_t ProbeWord(doc_id_t target) const noexcept {
    const auto word = target / kBits;
    const auto rest = _words[word] & (~uint64_t{0} << (target % kBits));
    return word * kBits + std::countr_zero(rest);
  }

  doc_id_t ProbeWindows(doc_id_t target) const noexcept {
    const auto word = target / kBits;
    if (word >= _count) {
      return doc_limits::kEOF;
    }
    const auto window = word / detail::kWindowWords;
    const auto stop = std::min<uint32_t>(
      _count, static_cast<uint32_t>((window + 1) * detail::kWindowWords));
    const auto doc = NextSetBit(_words, target, stop);
    if (doc != stop * kBits) {
      return doc;
    }
    if (stop == _count) {
      return doc_limits::kEOF;
    }
    const auto next =
      NextSetBit(_windows->filled.get(), window + 1, _windows->count);
    return NextSetBit(_words, next * detail::kWindowDocs, _count);
  }

  std::shared_ptr<const detail::BitsetStorage> _set;
  const uint64_t* _words;
  const detail::BitsetStorage::Windows* _windows;
  uint32_t _count;
  uint32_t _plain;
  doc_id_t _from = doc_limits::kInvalid;
  doc_id_t _next = doc_limits::kInvalid;
};

}  // namespace irs::probe
