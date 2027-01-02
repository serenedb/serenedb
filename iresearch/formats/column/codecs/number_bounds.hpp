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

#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/utils/encoding/block_bounds.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/row_set.hpp"

namespace irs::codecs {

template<typename U>
encoding::ValueList FindList(size_t rows, encoding::Buffer& bytes,
                             std::span<const byte_type> source = {}) {
  const size_t size = bytes.size();
  bytes.resize(size + encoding::kReadSlack);
  encoding::PartCursor in{{bytes.data(), size}, source};
  PartHead::Take(in);
  const auto list = encoding::OpenNumbers<U>(in, rows)->List();
  bytes.resize(size);
  return list;
}

template<typename U>
size_t BlocksWithLooseBounds(const encoding::NumberWriter& numbers, size_t rows,
                             size_t begin, encoding::Buffer& bytes) {
  const size_t size = bytes.size();
  bytes.resize(size + encoding::kReadSlack);
  encoding::PartCursor in{{bytes.data(), size}};
  in.Advance(begin);
  const auto stored = encoding::OpenNumbers<U>(in, rows);
  size_t loose = 0;
  for (size_t block = 0; block != encoding::BlocksOf(rows); ++block) {
    const uint64_t inside = numbers.Most()[block] - numbers.Least()[block];
    encoding::ValueRange<U> range;
    loose += !stored->Bounds(block, range) ||
                 uint64_t{static_cast<U>(range.most - range.least)} / 4 > inside
               ? 1
               : 0;
  }
  bytes.resize(size);
  return loose;
}

template<typename U>
bool AppendBounds(const encoding::NumberWriter& numbers, size_t rows,
                  size_t begin, encoding::Buffer& bytes) {
  constexpr size_t kLeastPerBound = 64;
  const size_t size = bytes.size();
  const size_t blocks = encoding::BlocksOf(rows);
  if (blocks < 2 || numbers.Least().size() != blocks ||
      !encoding::ExcludeBlocks(numbers.Least(), numbers.Most()) ||
      BlocksWithLooseBounds<U>(numbers, rows, begin, bytes) * 4 < blocks) {
    return false;
  }
  encoding::WriteBlockBounds(numbers.Least(), numbers.Most(), bytes);
  if ((bytes.size() - size) * kLeastPerBound > size) {
    bytes.resize(size);
    return false;
  }
  return true;
}

}  // namespace irs::codecs
