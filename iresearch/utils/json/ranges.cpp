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

#include "iresearch/utils/json/ranges.hpp"

#include "iresearch/utils/string/util.hpp"

namespace duckdb {

static ByteSet JsonControlsWith(std::string_view bytes) {
  ByteSet set(bytes);
  set.AddRange('\x00', '\x1F');
  return set;
}

static ByteSet JsonWrittenBytes() {
  ByteSet set = JsonControlsWith("\"\\");
  set.AddRange('\x80', '\xFF');
  return set;
}

const ByteSet JSON_QUOTED_BYTES = JsonControlsWith("\"\\");
const ByteSet JSON_ESCAPED_BYTES = JsonControlsWith("\\");
const ByteSet JSON_WRITTEN_BYTES = JsonWrittenBytes();

namespace {

struct JsonSpan {
  uint64_t escape_carry = 0;
  uint64_t in_string = 0;
  int64_t delta = 0;
  int64_t flipped_delta = 0;
};

JsonSpan ScanSpan(const char* data, idx_t size, uint64_t escape_carry,
                  uint64_t in_string) {
  int64_t opens = 0;
  int64_t closes = 0;
  int64_t opens_outside = 0;
  int64_t closes_outside = 0;
  ScanJsonBlocks(data, size, escape_carry, in_string,
                 [&](const JsonBlock& block) {
                   const uint64_t open = block.Marks('{', '[');
                   const uint64_t close = block.Marks('}', ']');
                   opens += std::popcount(open);
                   closes += std::popcount(close);
                   opens_outside += std::popcount(open & ~block.strings);
                   closes_outside += std::popcount(close & ~block.strings);
                   return true;
                 });
  JsonSpan span;
  span.escape_carry = escape_carry;
  span.in_string = in_string;
  span.delta = opens_outside - closes_outside;
  span.flipped_delta = (opens - opens_outside) - (closes - closes_outside);
  return span;
}

JsonRangeOrigin EndOrigin(bool in_string, uint64_t escape_carry) {
  if (!in_string) {
    return JsonRangeOrigin::OUTSIDE;
  }
  return escape_carry ? JsonRangeOrigin::ESCAPED : JsonRangeOrigin::STRING;
}

JsonRangeEntry Entry(JsonRangeOrigin origin, int64_t depth) {
  JsonRangeEntry entry;
  entry.end.origin = origin;
  entry.end.depth = depth;
  entry.computed = true;
  return entry;
}

uint64_t StartEscapeCarry(JsonRangeOrigin origin) {
  return origin == JsonRangeOrigin::ESCAPED ? 1 : 0;
}

uint64_t StartInString(JsonRangeOrigin origin) {
  return origin == JsonRangeOrigin::STRING || origin == JsonRangeOrigin::ESCAPED
           ? ~uint64_t(0)
           : 0;
}

}  // namespace

void JsonRangeTransfers(const char* data, idx_t size, JsonRangeEntry& outside,
                        JsonRangeEntry& string) {
  const auto span = ScanSpan(data, size, 0, 0);
  const bool in_string = span.in_string != 0;
  outside = Entry(EndOrigin(in_string, span.escape_carry), span.delta);
  string = Entry(EndOrigin(!in_string, span.escape_carry), span.flipped_delta);
}

JsonRangeEntry JsonRangeTransfer(const char* data, idx_t size,
                                 JsonRangeOrigin origin, bool file_start) {
  if (origin == JsonRangeOrigin::OUTSIDE || origin == JsonRangeOrigin::STRING) {
    JsonRangeEntry outside;
    JsonRangeEntry string;
    JsonRangeTransfers(data, size, outside, string);
    return origin == JsonRangeOrigin::OUTSIDE ? outside : string;
  }
  idx_t position = 0;
  uint64_t escape_carry = StartEscapeCarry(origin);
  uint64_t in_string = StartInString(origin);
  if (origin != JsonRangeOrigin::ESCAPED) {
    if (file_start) {
      position = StringUtil::ByteOrderMarkSize({data, size});
    }
    position = JsonSkipSpace(data, size, position);
    if (position == size) {
      return Entry(JsonRangeOrigin::BEFORE_ARRAY, 0);
    }
  }
  const auto span =
    ScanSpan(data + position, size - position, escape_carry, in_string);
  return Entry(EndOrigin(span.in_string != 0, span.escape_carry), span.delta);
}

idx_t JsonArraySeparator(const char* data, idx_t size,
                         const JsonRangeStart& start) {
  idx_t position = 0;
  int64_t depth = start.depth;
  uint64_t escape_carry = StartEscapeCarry(start.origin);
  uint64_t in_string = StartInString(start.origin);
  if (start.origin == JsonRangeOrigin::BEFORE_ARRAY) {
    position = JsonSkipSpace(data, size, position);
    if (position == size || data[position] != '[') {
      return DConstants::INVALID_INDEX;
    }
    position++;
    depth = 1;
  } else if (depth <= 0) {
    return DConstants::INVALID_INDEX;
  }
  idx_t found = DConstants::INVALID_INDEX;
  ScanJsonBlocks(
    data + position, size - position, escape_carry, in_string,
    [&](const JsonBlock& block) {
      const uint64_t open = block.Opens();
      const uint64_t close = block.Closes();
      const uint64_t comma = block.Marks(',') & ~block.strings;
      for (uint64_t marks = open | close | comma; marks; marks &= marks - 1) {
        const auto bit = std::countr_zero(marks);
        const uint64_t mark = uint64_t(1) << bit;
        if (open & mark) {
          depth++;
        } else if (close & mark) {
          if (--depth <= 0) {
            return false;
          }
        } else if (depth == 1) {
          found = position + block.offset + static_cast<idx_t>(bit);
          return false;
        }
      }
      return true;
    });
  return found;
}

idx_t JsonValueStart(const char* data, idx_t size,
                     const JsonRangeStart& start) {
  int64_t depth = start.depth;
  uint64_t escape_carry = StartEscapeCarry(start.origin);
  uint64_t in_string = StartInString(start.origin);
  idx_t found = DConstants::INVALID_INDEX;
  ScanJsonBlocks(
    data, size, escape_carry, in_string, [&](const JsonBlock& block) {
      const uint64_t open = block.Opens();
      const uint64_t close = block.Closes();
      const uint64_t opening = block.quotes & block.strings;
      for (uint64_t marks = open | close | opening; marks; marks &= marks - 1) {
        const auto bit = std::countr_zero(marks);
        const uint64_t mark = uint64_t(1) << bit;
        if (close & mark) {
          depth--;
          continue;
        }
        if (depth == 0) {
          found = block.offset + static_cast<idx_t>(bit);
          return false;
        }
        if (open & mark) {
          depth++;
        }
      }
      return true;
    });
  return found;
}

}  // namespace duckdb
