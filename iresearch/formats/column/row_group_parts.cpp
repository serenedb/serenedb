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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

constexpr size_t kMostBytes = size_t{96} << 20;
constexpr size_t kLargestPart = size_t{16} << 20;

}  // namespace

const PartPlace& RowGroupParts::Add(uint64_t row_group, uint64_t column,
                                    codecs::EncodedPart part) {
  RowGroups full;
  const PartPlace* added = nullptr;
  {
    const absl::MutexLock lock{_mutex};
    auto& place = _places.emplace_back(PartPlace{.kind = part.kind});
    added = &place;
    const auto bytes = part.bytes.capacity();
    if (part.size > kLargestPart) {
      full.emplace_back().parts.push_back({std::move(part), &place, column});
    } else {
      auto& open = _open[row_group];
      open.parts.push_back({std::move(part), &place, column});
      open.bytes += bytes;
      _bytes += bytes;
      if (_bytes > kMostBytes) {
        full = TakeComplete();
        if (full.empty()) {
          const auto largest = std::max_element(
            _open.begin(), _open.end(), [](const auto& a, const auto& b) {
              return a.second.bytes < b.second.bytes;
            });
          full.push_back(Take(largest->first));
        }
      }
    }
  }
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
  Relate(complete);
  if (_order == PartOrder::ByColumn) {
    const absl::MutexLock lock{_mutex};
    _bytes += complete.bytes;
    _complete.push_back(std::move(complete));
    return;
  }
  RowGroups full;
  full.push_back(std::move(complete));
  Write(std::move(full));
}

void RowGroupParts::Finish() {
  RowGroups rest;
  {
    const absl::MutexLock lock{_mutex};
    rest = TakeComplete();
    while (!_open.empty()) {
      rest.push_back(Take(_open.begin()->first));
    }
  }
  Write(std::move(rest));
}

RowGroupParts::RowGroup RowGroupParts::Take(uint64_t row_group) {
  const auto it = _open.find(row_group);
  SDB_ASSERT(it != _open.end());
  auto taken = std::move(it->second);
  taken.number = row_group;
  _bytes -= taken.bytes;
  _open.erase(it);
  return taken;
}

RowGroupParts::RowGroups RowGroupParts::TakeComplete() {
  for (const auto& row_group : _complete) {
    _bytes -= row_group.bytes;
  }
  return std::exchange(_complete, {});
}

void RowGroupParts::Relate(RowGroup& row_group) {
  auto& waiting = row_group.parts;
  if (std::exchange(row_group.related, true) || waiting.size() < 2) {
    return;
  }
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

void RowGroupParts::Write(RowGroups row_groups) {
  absl::c_sort(row_groups, [](const RowGroup& a, const RowGroup& b) {
    return a.number < b.number;
  });
  std::vector<const Waiting*> order;
  for (auto& row_group : row_groups) {
    Relate(row_group);
    for (const auto& one : row_group.parts) {
      order.push_back(&one);
    }
  }
  absl::c_stable_sort(order, [](const Waiting* a, const Waiting* b) {
    return a->column < b->column;
  });
  for (const auto* one : order) {
    const auto& part = one->part;
    auto& place = *one->place;
    place.kind = part.kind;
    place.size = part.size;
    place.front_size = part.front_size;
    place.list = part.list;
    if (part.size != 0) {
      const std::string_view bytes{
        reinterpret_cast<const char*>(part.bytes.data()), part.size};
      place.offset = _ctx.Blocks().AppendAligned({&bytes, 1});
    }
  }
  for (const auto& row_group : row_groups) {
    for (const auto& [part, place, column] : row_group.parts) {
      if (part.source != codecs::EncodedPart::kAlone) {
        place->source_offset = row_group.parts[part.source].place->offset;
        place->source_size = part.source_size;
      }
    }
  }
}

}  // namespace irs
