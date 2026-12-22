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

#include "iresearch/formats/column/codecs/text/values.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"

namespace irs::codecs::text {
namespace {

using duckdb::string_t;

}  // namespace

Values::Values(ColumnDataCheckpointData& data) {
  auto& last_distinct = data.tuning.strings.last_distinct;
  const uint64_t rows = data.rows.count;
  codes.reserve(rows);
  const auto expected =
    last_distinct == 0 ? rows : std::min(rows, last_distinct);
  distinct.reserve(expected);
  _codes.reserve(expected);
  for (const auto& chunk : data.rows.chunks) {
    Add(chunk.data);
  }
  last_distinct = distinct.size();
}

void Values::Add(const duckdb::Vector& input) {
  const auto base = codes.size();
  codes.resize(base + input.size());
  auto* out = codes.data() + base;
  const auto* last = _last;
  auto last_code = _last_code;
  uint64_t nulls = 0;
  uint64_t bytes = 0;
  for (const auto entry : input.Values<string_t>()) {
    auto& code = out[entry.GetIndex()];
    if (!entry.IsValid()) {
      code = 0;
      ++nulls;
      continue;
    }
    const auto& value = entry.GetValueUnsafe();
    bytes += value.GetSize();
    if (last && value == *last) {
      code = last_code;
      continue;
    }
    last = &value;
    last_code =
      *_codes.lazy_emplace(value, [&](const auto& construct) noexcept {
        construct(static_cast<uint32_t>(distinct.size() + 1));
      });
    if (last_code > distinct.size()) {
      distinct.push_back(value);
    }
    code = last_code;
  }
  _last = last;
  _last_code = last_code;
  null_count += nulls;
  raw += bytes;
}

}  // namespace irs::codecs::text
namespace irs::codecs {

Features TextFeatures(ColumnDataCheckpointData& data) {
  return data.Get<text::Values>().GetFeatures();
}

uint64_t TextBytes(ColumnDataCheckpointData& data) {
  return data.Get<text::Values>().raw;
}

}  // namespace irs::codecs
