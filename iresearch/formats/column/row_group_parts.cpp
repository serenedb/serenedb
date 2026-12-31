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

#include "iresearch/formats/column/row_group_parts.hpp"

#include <algorithm>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

constexpr size_t kMostBytes = size_t{96} << 20;
constexpr size_t kLargestPart = size_t{16} << 20;

}  // namespace

const PartPlace& RowGroupParts::Add(uint64_t row_group,
                                    codecs::EncodedPart part) {
  RowGroup alone;
  RowGroup full;
  const PartPlace* added = nullptr;
  {
    const absl::MutexLock lock{_mutex};
    auto& place = _places.emplace_back(PartPlace{.kind = part.kind});
    added = &place;
    const auto bytes = part.bytes.capacity();
    if (part.size > kLargestPart) {
      alone.parts.push_back({std::move(part), &place});
    } else {
      auto& open = _open[row_group];
      open.parts.push_back({std::move(part), &place});
      open.bytes += bytes;
      _bytes += bytes;
      if (_bytes > kMostBytes) {
        const auto largest = std::max_element(
          _open.begin(), _open.end(), [](const auto& a, const auto& b) {
            return a.second.bytes < b.second.bytes;
          });
        full = Take(largest->first);
      }
    }
  }
  Write(std::move(alone));
  Write(std::move(full));
  return *added;
}

void RowGroupParts::Deliver(uint64_t row_group, size_t columns) {
  RowGroup complete;
  {
    const absl::MutexLock lock{_mutex};
    if (++_open[row_group].columns < columns) {
      return;
    }
    complete = Take(row_group);
  }
  Write(std::move(complete));
}

void RowGroupParts::Finish() {
  for (;;) {
    RowGroup rest;
    {
      const absl::MutexLock lock{_mutex};
      if (_open.empty()) {
        return;
      }
      rest = Take(_open.begin()->first);
    }
    Write(std::move(rest));
  }
}

RowGroupParts::RowGroup RowGroupParts::Take(uint64_t row_group) {
  const auto it = _open.find(row_group);
  SDB_ASSERT(it != _open.end());
  auto taken = std::move(it->second);
  _bytes -= taken.bytes;
  _open.erase(it);
  return taken;
}

void RowGroupParts::Write(RowGroup row_group) {
  auto& waiting = row_group.parts;
  if (waiting.empty()) {
    return;
  }
  if (waiting.size() > 1) {
    std::vector<codecs::EncodedPart> parts;
    parts.reserve(waiting.size());
    for (auto& one : waiting) {
      parts.push_back(std::move(one.part));
    }
    codecs::EncoderPool::Lease encoder{_ctx.Encoders()};
    codecs::RelateParts(parts, encoder->numbers);
    for (size_t i = 0; i != waiting.size(); ++i) {
      waiting[i].part = std::move(parts[i]);
    }
  }
  for (auto& [part, place] : waiting) {
    place->kind = part.kind;
    place->size = part.size;
    place->front_size = part.front_size;
    if (part.size != 0) {
      const std::string_view bytes{
        reinterpret_cast<const char*>(part.bytes.data()), part.size};
      place->offset = _ctx.Blocks().AppendAligned({&bytes, 1});
    }
  }
  for (auto& [part, place] : waiting) {
    if (part.source != codecs::EncodedPart::kAlone) {
      place->source_offset = waiting[part.source].place->offset;
      place->source_size = part.source_size;
    }
  }
}

}  // namespace irs
