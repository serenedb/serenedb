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

#include "iresearch/utils/encoding/packed_line.hpp"

#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs::encoding;

template<typename T>
void CheckCopies(const PackedLine& line, const std::vector<uint64_t>& values) {
  for (const size_t first : {0, 1, 7, 100}) {
    for (const size_t count : {0, 1, 15, 16, 17, 33, 200}) {
      if (first + count > values.size()) {
        continue;
      }
      std::vector<T> copied(count);
      line.Copy(first, count, copied.data());
      for (size_t i = 0; i != count; ++i) {
        ASSERT_EQ(static_cast<T>(values[first + i]), copied[i])
          << i << " of " << count << " from " << first;
      }
    }
  }
}

void Check(const std::vector<uint64_t>& values) {
  Buffer bytes;
  WritePackedLine(values, bytes);
  ASSERT_EQ(bytes.size(), PackedLineBytes(values));
  const tests::GuardedPart part{bytes};
  PartCursor in{part.Bytes()};
  PackedLine line;
  line.Open(in, values.size());
  ASSERT_TRUE(in.AtEnd());
  for (size_t i = 0; i != values.size(); ++i) {
    ASSERT_EQ(values[i], line[i]) << "value " << i;
  }
  ASSERT_NO_FATAL_FAILURE(CheckCopies<uint8_t>(line, values));
  ASSERT_NO_FATAL_FAILURE(CheckCopies<uint16_t>(line, values));
  ASSERT_NO_FATAL_FAILURE(CheckCopies<uint32_t>(line, values));
  ASSERT_NO_FATAL_FAILURE(CheckCopies<uint64_t>(line, values));
}

TEST(PackedLineTest, CopiesOfAnyStretchMatchTheValues) {
  std::mt19937_64 gen{44};
  for (unsigned bits = 0; bits <= 64; ++bits) {
    for (const uint64_t step : {uint64_t{0}, uint64_t{3}, uint64_t{1} << 40}) {
      SCOPED_TRACE(testing::Message() << bits << " bits, step " << step);
      std::vector<uint64_t> values(333);
      for (size_t i = 0; i != values.size(); ++i) {
        values[i] = 17 + i * step + (bits == 0 ? 0 : gen() >> (64 - bits));
      }
      ASSERT_NO_FATAL_FAILURE(Check(values));
    }
  }
}

}  // namespace
