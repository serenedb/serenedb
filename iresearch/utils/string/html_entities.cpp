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

#include "iresearch/utils/string/html_entities.hpp"

#include <absl/base/internal/unaligned_access.h>

#include <bit>
#include <iterator>

namespace irs {
namespace {

struct Entry {
  uint16_t offset;
  uint8_t size;
  HtmlEntity codepoints;
};

#include "iresearch/utils/string/html_entities.gen.inc"

constexpr size_t kMinName = 2;
constexpr size_t kMaxName = 32;
constexpr uint64_t kMultiplier = 0x9E3779B97F4A7C15;
constexpr int kSlotShift = 64 - std::countr_zero(std::size(kEntries));

uint64_t HashName(std::string_view name) noexcept {
  const auto size = name.size();
  const auto mix = [&]<typename T>(T (*load)(const void*)) {
    const uint64_t first = load(name.data());
    const uint64_t last = load(name.data() + size - sizeof(T));
    return ((first ^ size) * kMultiplier) ^ last;
  };
  auto hash =
    size >= sizeof(uint64_t)   ? mix(absl::base_internal::UnalignedLoad64)
    : size >= sizeof(uint32_t) ? mix(absl::base_internal::UnalignedLoad32)
                               : mix(absl::base_internal::UnalignedLoad16);
  hash = (hash ^ hash >> 32) * kMultiplier;
  return hash ^ hash >> 32;
}

}  // namespace

const HtmlEntity* FindHtmlEntity(std::string_view name) noexcept {
  if (name.size() < kMinName || name.size() > kMaxName) {
    return nullptr;
  }
  const auto hash = HashName(name);
  const auto seed = kSeeds[hash % std::size(kSeeds)];
  const auto& entry = kEntries[(hash ^ seed) * kMultiplier >> kSlotShift];
  return kNames.substr(entry.offset, entry.size) == name ? &entry.codepoints
                                                         : nullptr;
}

}  // namespace irs
