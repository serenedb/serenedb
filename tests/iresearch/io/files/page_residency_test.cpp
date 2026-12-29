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

#include <absl/cleanup/cleanup.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <random>
#include <span>
#include <vector>

#include "iresearch/io/files/page_residency.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/scripted_file_system.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::idx_t;
using duckdb::PageResidency;
using duckdb::PageResidencyMap;

class PageResidencyTest : public TestBase {};

TEST_F(PageResidencyTest, TracksPagesWithinOneEpoch) {
  PageResidencyMap map;
  map.Reset(200);
  EXPECT_FALSE(map.Valid(7));
  ASSERT_TRUE(map.Adopt(7));
  EXPECT_TRUE(map.Valid(7));
  EXPECT_EQ(map.Test(0, 199), 0);

  map.Set(60, 130);
  EXPECT_EQ(map.Test(60, 130), 71);
  EXPECT_EQ(map.Test(63, 64), 2);
  EXPECT_TRUE(map.Test(128));
  EXPECT_FALSE(map.Test(59));
  EXPECT_FALSE(map.Test(131));
  EXPECT_EQ(map.Test(59, 130), 0);
  EXPECT_EQ(map.Test(60, 131), 71);
  EXPECT_EQ(map.Test(128, 199), 3);
  map.Set(199);
  EXPECT_TRUE(map.Test(199));
  EXPECT_EQ(map.Test(198, 199), 0);

  EXPECT_FALSE(map.Adopt(6));
  EXPECT_TRUE(map.Valid(7));
  EXPECT_EQ(map.Test(60, 130), 71);
  ASSERT_TRUE(map.Adopt(8));
  EXPECT_TRUE(map.Valid(8));
  EXPECT_FALSE(map.Valid(7));
  EXPECT_FALSE(map.Test(60));
  EXPECT_FALSE(map.Test(199));
}

TEST_F(PageResidencyTest, CountsConsecutivePagesAcrossWords) {
  constexpr idx_t kPages = 320;
  PageResidencyMap map;
  map.Reset(kPages);
  uint32_t epoch = 0;
  std::array<bool, kPages> pattern;
  const auto check = [&] {
    ASSERT_TRUE(map.Adopt(++epoch));
    for (idx_t page = 0; page < kPages; ++page) {
      if (pattern[page]) {
        map.Set(page);
      }
    }
    for (idx_t first = 0; first < kPages; ++first) {
      idx_t count = 0;
      for (idx_t last = first; last < kPages; ++last) {
        if (count == last - first && pattern[last]) {
          ++count;
        }
        ASSERT_EQ(map.Test(first, last), count)
          << epoch << " " << first << " " << last;
      }
    }
  };

  std::mt19937 rng{42};
  for (const double density : {0.0, 0.5, 0.97, 1.0}) {
    std::bernoulli_distribution warm{density};
    for (auto& value : pattern) {
      value = warm(rng);
    }
    ASSERT_NO_FATAL_FAILURE(check());
  }
  pattern.fill(true);
  for (const auto page : {63, 64, 127, 255, 256, 319}) {
    pattern[page] = false;
  }
  check();
}

TEST_F(PageResidencyTest, InvalidationEndsTheEpoch) {
  const auto epoch = PageResidency::Epoch();
  PageResidency::Invalidate();
  EXPECT_NE(PageResidency::Epoch(), epoch);
}

TEST_F(PageResidencyTest, TellsResidentPagesFromUntouchedPages) {
  constexpr idx_t kPages = 4;
  const auto page = static_cast<idx_t>(sysconf(_SC_PAGESIZE));
  const auto size = kPages * page;
  unsigned char pages[kPages];
  EXPECT_TRUE(PageResidency::IsResident(nullptr, 0));
  EXPECT_EQ(PageResidency::Query(nullptr, 0, pages), 0);
  tests::GuardedMemory mapping{size};
  auto* bytes = mapping.First();
  EXPECT_FALSE(PageResidency::IsResident(bytes, size));
  std::memset(bytes, 1, size);
  EXPECT_TRUE(PageResidency::IsResident(bytes, size));
  EXPECT_EQ(PageResidency::Query(bytes, size, std::span{pages}.first(1)), 0);
  ASSERT_EQ(PageResidency::Query(bytes, size, pages), page);
  EXPECT_NE(pages[0] & 1, 0);
}

TEST_F(PageResidencyTest, AMissingStretchDoesNotAnswerAtOnce) {
  const auto page = static_cast<idx_t>(sysconf(_SC_PAGESIZE));
  const auto step = 8 * page;
  const auto size = 16 * step + page / 2;
  tests::ScriptedMapping mapping{irs::bstring(size, 1)};
  const auto* bytes = mapping.GetData(0, size);
  const auto answers = [&] {
    mapping.faults = 0;
    return PageResidency::AnswersAtOnce(bytes, size, step);
  };
  const auto answers_soon = [&] {
    for (int tries = 0; tries != 1000; ++tries) {
      if (answers()) {
        return true;
      }
    }
    return false;
  };
  EXPECT_TRUE(answers_soon());
  EXPECT_EQ(mapping.faults, 0);

  ASSERT_NO_FATAL_FAILURE(mapping.Drop(0, 1));
  EXPECT_FALSE(answers());
  EXPECT_LE(mapping.faults, 1);
  for (const auto at : {idx_t{1}, 5 * step, 14 * step}) {
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(size));
    ASSERT_NO_FATAL_FAILURE(mapping.Drop(at + page - 1, 2 * step));
    EXPECT_FALSE(answers());
    EXPECT_LE(mapping.faults, 1);
  }

  ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(size));
  for (idx_t at = 0; at + step < size; at += step) {
    ASSERT_NO_FATAL_FAILURE(mapping.Drop(at + page, step - page));
  }
  EXPECT_FALSE(answers());
  EXPECT_LE(mapping.faults, 1);
}

constexpr idx_t kForcePoll = idx_t{1} << 40;

#ifdef RUSAGE_THREAD
TEST_F(PageResidencyTest, PollEndsTheEpochAfterAMajorFault) {
  constexpr idx_t kPages = 64;
  const auto page = static_cast<idx_t>(sysconf(_SC_PAGESIZE));
  const auto path = test_dir() / "page_residency_fault.bin";
  const std::vector<char> bytes(kPages * page, 'x');
  const auto fd = open(path.c_str(), O_CREAT | O_TRUNC | O_RDWR, 0644);
  ASSERT_GE(fd, 0);
  absl::Cleanup close_file = [&] { close(fd); };
  ASSERT_EQ(write(fd, bytes.data(), bytes.size()),
            static_cast<ssize_t>(bytes.size()));
  ASSERT_EQ(fsync(fd), 0);
  ASSERT_EQ(posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED), 0);
  auto* mapping = mmap(nullptr, bytes.size(), PROT_READ, MAP_SHARED, fd, 0);
  ASSERT_NE(mapping, MAP_FAILED);
  absl::Cleanup unmap = [&] { munmap(mapping, bytes.size()); };
  const auto* mapped = static_cast<const volatile char*>(mapping);

  PageResidency::Poll(kForcePoll);
  rusage before;
  ASSERT_EQ(getrusage(RUSAGE_THREAD, &before), 0);
  idx_t read_pages = 0;
  for (idx_t offset = 0; offset < bytes.size(); offset += page) {
    read_pages += mapped[offset] == 'x';
  }
  rusage after;
  ASSERT_EQ(getrusage(RUSAGE_THREAD, &after), 0);
  const auto epoch = PageResidency::Epoch();
  const bool ended = PageResidency::Poll(kForcePoll);
  if (after.ru_majflt != before.ru_majflt) {
    EXPECT_TRUE(ended);
    EXPECT_NE(PageResidency::Epoch(), epoch);
  }
  EXPECT_EQ(read_pages, kPages);
}
#endif

TEST_F(PageResidencyTest, PollOnlyReportsTheCallingThreadsEvictions) {
  const auto poll = [](idx_t bytes) {
    bool evicted = false;
    for (idx_t offset = 0; offset < bytes; offset += PageResidency::kPageSize) {
      evicted |= PageResidency::Poll(PageResidency::kPageSize);
    }
    return evicted;
  };
  while (true) {
    PageResidency::Poll(kForcePoll);
    const auto epoch = PageResidency::Epoch();
    bool evicted = poll(16ULL * 1024 * 1024);
    PageResidency::Invalidate();
    evicted |= poll(2ULL * 1024 * 1024);
    if (PageResidency::Epoch() == epoch + 1) {
      EXPECT_FALSE(evicted);
      break;
    }
  }
}

}  // namespace
