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

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/encoding/page_layout.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class PlainSearch {
 public:
  using Mask = std::array<uint64_t, kPageTexts / 64>;

  static constexpr size_t kReach = 32;

  PlainSearch(std::string_view needle, bool prefix);

  template<typename Ends>
  Mask Find(const char* texts, size_t bytes, Ends&& ends) {
    if (_prefix) {
      return Starting(texts, std::forward<Ends>(ends)());
    }
    return Scan(texts, bytes) ? Holding(std::forward<Ends>(ends)()) : Mask{};
  }

 private:
  struct Place {
    uint8_t at;
    char byte;
  };

  using Places = std::array<Place, 3>;

  void Choose(const char* texts, size_t bytes) noexcept;
  bool Scan(const char* texts, size_t bytes);
  bool IsAt(const char* text) const noexcept;
  Mask Holding(std::span<const uint32_t> ends);
  Mask Starting(const char* texts,
                std::span<const uint32_t> ends) const noexcept;

  std::string _text;
  bool _prefix;
  bool _chosen = false;
  Places _places;
  std::array<char, kReach> _first{};
  size_t _found = 0;
  ScratchVector<uint64_t> _hits;
  ScratchVector<uint32_t> _before;
};

}  // namespace irs::encoding
