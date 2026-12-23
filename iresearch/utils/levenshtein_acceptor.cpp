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

#include "iresearch/utils/levenshtein_acceptor.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <memory>
#include <vector>

#include "iresearch/utils/string_distance/units.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs {
namespace {

constexpr uint32_t kInvalidSymbol = utf8_utils::kInvalidChar32;
constexpr size_t kUnknownState = 0xFFFF;
constexpr size_t kMaxSteps = size_t{1} << 16;
constexpr size_t kKinds = 5;
constexpr std::array<uint8_t, 128> kHighKinds = [] {
  std::array<uint8_t, 128> kinds{};
  for (uint32_t label = 0x80; label != 0x100; ++label) {
    kinds[label - 0x80] = label < 0xC0   ? 0
                          : label < 0xC2 ? 4
                          : label < 0xE0 ? 1
                          : label < 0xF0 ? 2
                          : label < 0xF5 ? 3
                                         : 4;
  }
  return kinds;
}();

std::vector<char32_t> SymbolsOf(bytes_view target, TextUnit unit) {
  if (unit == TextUnit::Byte) {
    return {target.begin(), target.end()};
  }
  std::vector<char32_t> symbols(target.size() + string_distance::kDecodeMargin);
  size_t size = 0;
  for (auto rest = ViewCast<char>(target); !rest.empty();) {
    const auto valid = utf8_utils::ValidPrefixLength(rest.data(), rest.size());
    size += string_distance::DecodeCharacters(
              rest.substr(0, valid), symbols.data() + size,
              string_distance::UnitCodes<char32_t>{})
              .size;
    rest.remove_prefix(valid);
    if (!rest.empty()) {
      symbols[size++] = kInvalidSymbol;
      rest.remove_prefix(1);
    }
  }
  symbols.resize(size);
  return symbols;
}

}  // namespace

LevenshteinAcceptor::LevenshteinAcceptor(
  const ParametricDescription& description, bytes_view prefix,
  bytes_view target, TextUnit unit)
  : _description{&description},
    _transitions{description.transitions()},
    _prefix{prefix},
    _target{SymbolsOf(target, unit)},
    _slot_values{std::make_unique_for_overwrite<uint32_t[]>(
      Slots::Values(_target.size()))},
    _slot_of{_slot_values.get()},
    _chi_size{static_cast<uint32_t>(description.chi_size())},
    _mask{description.chi_max() - 1},
    _no_distance{static_cast<byte_type>(description.max_distance() + 1)},
    _unit{unit} {
  // The trailing word is what lets an unaligned read take `word + 1`
  // unconditionally.
  _words = _target.size() / kWordBits + 2;
  _chi.reserve((_target.size() + 1) * _words);
  _chars.reserve(_target.size());
  const auto new_slot = [this] {
    const auto slot = static_cast<uint32_t>(_chi.size() / _words);
    _chi.resize(_chi.size() + _words, 0);
    return slot;
  };
  new_slot();
  for (size_t i = 0; i != _target.size(); ++i) {
    const auto c = _target[i];
    if (c == kInvalidSymbol) {
      _chars.push_back({0, kZeroSlot});
      continue;
    }
    uint32_t& slot = _slot_of[c];
    if (slot == kZeroSlot) {
      slot = new_slot();
    }
    _chars.push_back(
      {unit == TextUnit::Byte ? static_cast<byte_type>(c) : LeadByte(c), slot});
    _chi[size_t{slot} * _words + i / kWordBits] |= uint64_t{1}
                                                   << (i % kWordBits);
    if (c >= 0x80 && unit != TextUnit::Byte) {
      _leads[LeadByte(c)] = true;
      if (c >= 0x10000) {
        _partials.push_back(PartialKey(c >> 12, 2));
      }
      if (c >= 0x800) {
        _partials.push_back(PartialKey(c >> 6, 1));
      }
    }
  }
  AddBytes(_bytes.required, _prefix);
  std::array<uint32_t, 0x80> counts{};
  for (const auto c : _target) {
    if (c < counts.size()) {
      ++counts[c];
    }
  }
  for (uint32_t c = 0; c != counts.size(); ++c) {
    if (counts[c] > description.max_distance()) {
      _bytes.required.Add(static_cast<byte_type>(c));
    }
  }
  absl::c_sort(_partials);
  _partials.erase(std::ranges::unique(_partials).begin(), _partials.end());
  _slots = _chi.size() / _words;
  const size_t offsets = _target.size() + _chi_size + 1;
  if (description.size() < kUnknownState &&
      offsets + _chi_size <= kOffsetMask &&
      description.size() * offsets * _slots <= kMaxSteps) {
    _offsets = offsets;
    _stride = offsets * _slots;
    _steps.assign(description.size() * _stride, kUnknownStep);
  }
}

size_t LevenshteinAcceptor::MaxStates() const noexcept {
  const size_t partials =
    _unit == TextUnit::Byte
      ? 0
      : static_cast<size_t>(absl::c_count(_leads, true)) + _partials.size() + 3;
  const size_t offsets =
    _target.size() + _chi_size * (_description->max_distance() + 1) + 1;
  return _description->size() * offsets * (partials + 1) + _prefix.size();
}

std::array<uint8_t, 256> LevenshteinAcceptor::Bytemap() const {
  std::array<bool, 256> own{};
  for (const auto label : _prefix) {
    own[label] = true;
  }
  for (const auto c : _target) {
    if (c < 0x80 || _unit == TextUnit::Byte || c == kInvalidSymbol) {
      continue;
    }
    own[LeadByte(c)] = true;
    const uint32_t continuations = utf8_utils::LengthFromChar32(c) - 1;
    for (uint32_t i = 0; i != continuations; ++i) {
      own[0x80 | ((c >> (6 * i)) & 0x3FU)] = true;
    }
  }
  std::array<uint8_t, 256> bytemap{};
  std::vector<int32_t> classes_of(_slots, -1);
  std::array<int32_t, kKinds> kinds;
  kinds.fill(-1);
  uint32_t classes = 0;
  for (uint32_t label = 0; label != bytemap.size(); ++label) {
    if (own[label]) {
      bytemap[label] = static_cast<uint8_t>(classes++);
      continue;
    }
    auto& c = label < 0x80 || _unit == TextUnit::Byte
                ? classes_of[Slot(label)]
                : kinds[kHighKinds[label - 0x80]];
    if (c < 0) {
      c = static_cast<int32_t>(classes++);
    }
    bytemap[label] = static_cast<uint8_t>(c);
  }
  return bytemap;
}

}  // namespace irs
