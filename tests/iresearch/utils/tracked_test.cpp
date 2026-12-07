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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_set.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <lz4hc.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/codecs/bytes/lz4.hpp>
#include <iresearch/formats/column/codecs/bytes/zstd.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/ivf/clustering.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/ann/shared_floor.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/search/detail/compiled_phrase.hpp>
#include <iresearch/search/detail/multiterm_collector.hpp>
#include <iresearch/search/detail/stats_arena.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/utils/containers/fixed.hpp>
#include <iresearch/utils/containers/flat_rows.hpp>
#include <iresearch/utils/containers/tracked_buffer.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/huge_page_allocator.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/tracked.hpp>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

constexpr size_t kMiB = size_t{1} << 20;
constexpr irs::field_id kName = 1;

tests::Reader BuildTermIndex(const tests::IndexDir& dir, irs::doc_id_t n) {
  auto session = dir.Session();
  for (irs::doc_id_t i = 0; i < n; ++i) {
    const duckdb::string_t value{i % 3 == 0 ? "b" : "a", 1};
    auto doc = session.Insert();
    const auto d = doc.DocId();
    EXPECT_TRUE(doc.WithField(
      kName, irs::StringLayout::kStrings, irs::IndexFeatures::Freq,
      [&](irs::FieldInverter& field) {
        return field.InvertKeywords([&](auto&& emit) { emit(value, d); });
      }));
  }
  dir.Commit(session);
  return dir.Read();
}

struct Logged {
  ~Logged() { log->push_back(id); }

  std::vector<int>* log;
  int id;
};

struct Plain {
  int64_t value;
};

TEST(TrackedTest, VectorChargesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::TrackedVector<uint64_t> values{irs::TrackedAllocator<>{budget}};
    values.reserve(kMiB);
    EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ArrayChargesItsSizeAndDestroysItsElements) {
  struct Noted {
    ~Noted() {
      if (log) {
        log->push_back(id);
      }
    }

    std::vector<int>* log = nullptr;
    int id = 0;
  };
  const auto base = TrackedMemory();
  std::vector<int> log;
  {
    irs::LocalBudget budget;
    const auto bytes = irs::MakeTrackedUniqueForOverwrite<irs::byte_type[]>(
      irs::TrackedAllocator<>{budget}, kMiB);
    EXPECT_EQ(base + static_cast<int64_t>(kMiB), TrackedMemory());
    const auto noted = irs::MakeTrackedUniqueForOverwrite<Noted[]>(
      irs::TrackedAllocator<>{budget}, 3);
    for (int i = 0; i != 3; ++i) {
      noted[i].log = &log;
      noted[i].id = i;
    }
  }
  EXPECT_EQ((std::vector<int>{0, 1, 2}), log);
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, QueriesAndPlansChargePerArenaBlock) {
  const auto& segment = irs::SegmentView::Empty();
  const auto base = TrackedMemory();
  {
    irs::LocalBudget memory_budget;
    irs::QueryMemory query_memory{memory_budget};
    irs::PlanMemory plan_memory{memory_budget};
    const auto build = [&] {
      irs::QueryBuilder::ptr query =
        irs::MakeArenaUnique<irs::AllQuery>(query_memory, segment, 1.f);
      auto node = query->PlanLead({.memory = plan_memory});
      EXPECT_TRUE(node);
      return std::pair{std::move(query), std::move(node)};
    };
    build();
    EXPECT_LT(base, TrackedMemory());
    query_memory.Rewind();
    plan_memory.Rewind();
    const auto warm = TrackedMemory();
    for (int segment_no = 0; segment_no != 4; ++segment_no) {
      build();
      EXPECT_EQ(warm, TrackedMemory());
      query_memory.Rewind();
      plan_memory.Rewind();
    }
    EXPECT_EQ(warm, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ReplanningAfterRewindChargesNothing) {
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  const auto reader = BuildTermIndex(dir, 3000);
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0];

  const irs::BM25 scorer;
  irs::ByTerm filter;
  *filter.mutable_field_id() = kName;
  filter.mutable_options()->term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  irs::LocalBudget stats_budget;
  irs::StatsArena stats{stats_budget};
  irs::PreparedCollector collector{filter, scorer, stats, 1};
  irs::LocalBudget memory_budget;
  irs::QueryMemory query_memory{memory_budget};
  const auto query = filter.PrepareSegment(
    segment, {.memory = query_memory, .collector = collector.Get()});
  collector.Finish();
  ASSERT_NE(nullptr, query);

  irs::PlanMemory plan_memory{memory_budget};
  irs::ColumnArgsFetcher fetcher{irs::TrackedAllocator<>{memory_budget}};
  const auto check = [&](std::string_view kind, auto&& plan) {
    SCOPED_TRACE(kind);
    int64_t planned = 0;
    const auto cycle = [&] {
      {
        auto root = plan();
        EXPECT_NE(nullptr, root);
        planned = TrackedMemory();
      }
      fetcher.Clear();
      plan_memory.Rewind();
    };
    cycle();
    cycle();
    const auto warm_planned = planned;
    const auto warm = TrackedMemory();
    for (int segment_no = 0; segment_no != 4; ++segment_no) {
      cycle();
      EXPECT_EQ(warm_planned, planned);
      EXPECT_EQ(warm, TrackedMemory());
    }
  };
  check("count", [&] { return query->PlanCount({.memory = plan_memory}); });
  check("docs", [&] { return query->PlanDocs({.memory = plan_memory}); });
  check("hits", [&] {
    return query->PlanScored(
      {.memory = plan_memory, .scorer = scorer, .fetcher = fetcher});
  });
  check("top", [&] {
    return query->PlanTop(
      {.memory = plan_memory, .scorer = scorer, .fetcher = fetcher, .k = 10});
  });
}

TEST(TrackedTest, ArenaOwnersDestroyTheirObjectsAndRewindRunsNothing) {
  std::vector<int> log;
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  {
    const auto first = irs::MakeArenaUnique<Logged>(arena, &log, 1);
    const auto second = irs::MakeArenaUnique<Logged>(arena, &log, 2);
    EXPECT_TRUE(log.empty());
  }
  EXPECT_EQ((std::vector<int>{2, 1}), log);
  auto third = irs::MakeArenaUnique<Logged>(arena, &log, 3);
  third.reset();
  EXPECT_EQ((std::vector<int>{2, 1, 3}), log);
  arena.Rewind();
  EXPECT_EQ((std::vector<int>{2, 1, 3}), log);
}

TEST(TrackedTest, ArenaOwnersDieBeforeTheirArenas) {
  std::vector<int> log;
  {
    irs::LocalBudget memory_budget;
    irs::PlanMemory plan_memory{memory_budget};
    auto planned = irs::MakeArenaUnique<Logged>(plan_memory, &log, 1);
    {
      irs::ArenaAllocator local{plan_memory.Account()};
      const auto scoped = irs::MakeArenaUnique<Logged>(local, &log, 2);
    }
    EXPECT_EQ((std::vector<int>{2}), log);
    planned.reset();
    plan_memory.Rewind();
    EXPECT_EQ((std::vector<int>{2, 1}), log);
    irs::QueryMemory query_memory{memory_budget};
    const auto queried = irs::MakeArenaUnique<Logged>(query_memory, &log, 3);
  }
  EXPECT_EQ((std::vector<int>{2, 1, 3}), log);
}

TEST(TrackedTest, ArenaObjectsTakeOnlyTheirOwnSize) {
  static_assert(std::is_trivially_destructible_v<Plain>);
  static_assert(!std::is_trivially_destructible_v<Logged>);
  static_assert(sizeof(irs::ArenaUniquePtr<Logged>) == sizeof(Logged*));
  std::vector<int> log;
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  const auto* plain = irs::ArenaNew<Plain>(arena, int64_t{1});
  EXPECT_EQ(1, plain->value);
  EXPECT_EQ(sizeof(Plain), arena.SizeInBytes());
  {
    const auto logged = irs::MakeArenaUnique<Logged>(arena, &log, 1);
    EXPECT_EQ(sizeof(Plain) + sizeof(Logged), arena.SizeInBytes());
  }
  EXPECT_EQ((std::vector<int>{1}), log);
}

TEST(TrackedTest, ArenaOwnerOfABaseDestroysTheDerivedObject) {
  struct Base {
    virtual ~Base() = default;
  };
  struct Derived final : Base {
    explicit Derived(std::vector<int>* log) : log{log} {}
    ~Derived() final { log->push_back(1); }

    std::vector<int>* log;
  };
  std::vector<int> log;
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  {
    const irs::ArenaUniquePtr<Base> base =
      irs::MakeArenaUnique<Derived>(arena, &log);
    EXPECT_TRUE(log.empty());
  }
  EXPECT_EQ((std::vector<int>{1}), log);
}

TEST(TrackedTest, ArenaGivesBackOnlyItsNewestAllocation) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  {
    std::vector<uint64_t, irs::ArenaStlAllocator<uint64_t>> values{
      irs::ArenaStlAllocator<uint64_t>{arena}};
    values.reserve(4);
    EXPECT_EQ(4 * sizeof(uint64_t), arena.SizeInBytes());
  }
  EXPECT_EQ(0, arena.SizeInBytes());
  auto* older = arena.Allocate<uint64_t>(2);
  arena.Allocate<uint64_t>(1);
  arena.Deallocate(older, 2 * sizeof(uint64_t));
  EXPECT_EQ(3 * sizeof(uint64_t), arena.SizeInBytes());
}

TEST(TrackedTest, ArenaAppenderGrowsInPlaceWhileNewest) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  irs::ArenaAppender<uint64_t> values{arena};
  for (uint64_t i = 0; i != 8; ++i) {
    values.push_back(i);
  }
  const auto* first = values.View().data();
  values.push_back(8);
  EXPECT_EQ(first, values.View().data());
  EXPECT_EQ(16 * sizeof(uint64_t), arena.SizeInBytes());
  arena.Allocate<uint64_t>(1);
  for (uint64_t i = 9; i != 17; ++i) {
    values.push_back(i);
  }
  EXPECT_NE(first, values.View().data());
  EXPECT_EQ(16, values.back());
  const auto done = values.Finish();
  EXPECT_TRUE(values.empty());
  ASSERT_EQ(17, done.size());
  for (uint64_t i = 0; i != done.size(); ++i) {
    EXPECT_EQ(i, done[i]);
  }
}

TEST(TrackedTest, ArenaAppenderFinishGivesBackSpareCapacityWhileNewest) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  irs::ArenaAppender<uint64_t> newest{arena};
  for (uint64_t i = 0; i != 3; ++i) {
    newest.push_back(i);
  }
  EXPECT_EQ(8 * sizeof(uint64_t), arena.SizeInBytes());
  const auto done = newest.Finish();
  EXPECT_EQ(3 * sizeof(uint64_t), arena.SizeInBytes());
  EXPECT_EQ(done.data() + done.size(), arena.Allocate<uint64_t>(1));
  EXPECT_EQ((std::vector<uint64_t>{0, 1, 2}),
            (std::vector<uint64_t>{done.begin(), done.end()}));

  irs::ArenaAppender<uint64_t> covered{arena};
  for (uint64_t i = 0; i != 3; ++i) {
    covered.push_back(i);
  }
  arena.Allocate<uint64_t>(1);
  const auto size = arena.SizeInBytes();
  EXPECT_EQ(3, covered.Finish().size());
  EXPECT_EQ(size, arena.SizeInBytes());
}

TEST(TrackedTest, FixedOnArenaDestroysItsElements) {
  static_assert(
    !std::is_trivially_destructible_v<irs::containers::Fixed<Logged>>);
  std::vector<int> log;
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  {
    irs::containers::Fixed<Logged> fixed{
      arena, 3, std::piecewise_construct,
      [&](size_t i) { return std::tuple{&log, static_cast<int>(i)}; }};
    irs::containers::Fixed<Logged> moved{std::move(fixed)};
    EXPECT_TRUE(fixed.empty());
    EXPECT_EQ(3, moved.size());
    EXPECT_TRUE(log.empty());
  }
  EXPECT_EQ((std::vector<int>{0, 1, 2}), log);
}

TEST(TrackedTest, ArenaAlignsOverAlignedObjects) {
  struct alignas(64) Wide {
    uint8_t bytes[64];
  };
  irs::LocalBudget budget;
  irs::ArenaAllocator arena{budget};
  arena.Allocate(3);
  auto* wide = arena.Allocate<Wide>(2);
  EXPECT_EQ(0, reinterpret_cast<uintptr_t>(wide) % alignof(Wide));
  irs::ArenaAppender<Wide> appender{arena};
  for (int i = 0; i != 9; ++i) {
    appender.emplace_back();
  }
  EXPECT_EQ(
    0, reinterpret_cast<uintptr_t>(appender.View().data()) % alignof(Wide));
}

TEST(TrackedTest, ArenaResizesOnlyItsNewestAllocationInPlace) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  auto* first = static_cast<char*>(arena.AllocateAligned(16, 8));
  EXPECT_EQ(first, arena.Reallocate(first, 16, 64, 8));
  EXPECT_EQ(64, arena.SizeInBytes());
  EXPECT_EQ(first, arena.Reallocate(first, 64, 32, 8));
  EXPECT_EQ(32, arena.SizeInBytes());
  std::memset(first, 'a', 32);
  arena.AllocateAligned(8, 8);
  EXPECT_EQ(first, arena.Reallocate(first, 32, 16, 8));
  EXPECT_EQ(40, arena.SizeInBytes());
  arena.Deallocate(first, 32);
  EXPECT_EQ(40, arena.SizeInBytes());
  auto* moved = static_cast<char*>(arena.Reallocate(first, 32, 128, 8));
  EXPECT_NE(first, moved);
  EXPECT_EQ(std::string(32, 'a'), (std::string_view{moved, 32}));
  EXPECT_EQ(168, arena.SizeInBytes());
  arena.Shrink(moved, 128, 32);
  EXPECT_EQ(72, arena.SizeInBytes());
}

TEST(TrackedTest, ArenaAlignsOnlyWhatAsksForIt) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  auto* first = static_cast<char*>(arena.Allocate(3));
  auto* second = static_cast<char*>(arena.Allocate(5));
  EXPECT_EQ(first + 3, second);
  auto* aligned = static_cast<char*>(arena.AllocateAligned(8, 8));
  EXPECT_EQ(0, reinterpret_cast<uintptr_t>(aligned) % 8);
  EXPECT_EQ(16, arena.SizeInBytes());
  EXPECT_EQ(aligned + 8, arena.Allocate<char>(1));
}

TEST(TrackedTest, ArenaLargeAllocationKeepsTheCurrentChunk) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  auto* first = static_cast<char*>(arena.Allocate(16));
  auto* large = arena.AllocateAligned(64 * 1024, 8);
  EXPECT_EQ(16 + 64 * 1024, arena.SizeInBytes());
  arena.Deallocate(large, 64 * 1024);
  EXPECT_EQ(16 + 64 * 1024, arena.SizeInBytes());
  EXPECT_EQ(first + 16, arena.Allocate(16));
}

TEST(TrackedTest, ScopedArenaLeavesItsParent) {
  std::vector<int> log;
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  arena.AllocateAligned(8, 8);
  {
    irs::ArenaAllocator local{arena.Account()};
    local.AllocateAligned(64, 8);
    const auto logged = irs::MakeArenaUnique<Logged>(local, &log, 1);
    EXPECT_LT(64, local.SizeInBytes());
  }
  EXPECT_EQ((std::vector<int>{1}), log);
  EXPECT_EQ(8, arena.SizeInBytes());
}

TEST(TrackedTest, ArenaWithoutKeepReturnsEverythingOnRewind) {
  const auto base = TrackedMemory();
  irs::LocalBudget budget;
  irs::ArenaAllocator arena{budget, {.first = 256, .keep = 0}};
  arena.AllocateAligned(64, 8);
  EXPECT_EQ(256, arena.AllocationSize());
  EXPECT_LT(base, TrackedMemory());
  arena.Rewind();
  EXPECT_EQ(0, arena.AllocationSize());
  budget.Trim();
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, NestedScopedArenasAreIndependent) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  irs::ArenaAllocator outer{arena.Account()};
  irs::ArenaAppender<uint64_t> values{outer};
  for (uint64_t i = 0; i != 1000; ++i) {
    irs::ArenaAllocator inner{outer.Account()};
    auto* noise = inner.Allocate<uint64_t>(4);
    std::fill_n(noise, 4, ~uint64_t{0});
    values.push_back(i);
  }
  const auto view = values.View();
  ASSERT_EQ(1000, view.size());
  for (uint64_t i = 0; i != view.size(); ++i) {
    EXPECT_EQ(i, view[i]);
  }
}

TEST(TrackedTest, ScopedArenasChargeNothingOnceWarm) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget;
    irs::ArenaAllocator arena{arena_budget};
    const auto scope = [&] {
      irs::ArenaAllocator local{arena.Account()};
      for (int i = 0; i != 64; ++i) {
        local.AllocateAligned(1024, 8);
      }
    };
    scope();
    scope();
    const auto warm = TrackedMemory();
    for (int i = 0; i != 4; ++i) {
      scope();
      EXPECT_EQ(warm, TrackedMemory());
    }
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ArenaStringsCopyOnlyWhatTheyCannotInline) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  const auto inlined = irs::ArenaString(arena, std::string_view{"short"});
  EXPECT_TRUE(inlined.IsInlined());
  EXPECT_EQ(0, arena.SizeInBytes());
  const std::string text(40, 'x');
  const auto first = irs::ArenaString(arena, std::string_view{text});
  EXPECT_EQ(std::string_view{text}, first.AsView());
  EXPECT_NE(text.data(), first.GetData());
  EXPECT_EQ(text.size(), arena.SizeInBytes());
  irs::ForgetString(arena, inlined);
  EXPECT_EQ(text.size(), arena.SizeInBytes());
  const auto second = irs::ArenaString(
    arena, irs::ViewCast<irs::byte_type>(std::string_view{text}));
  irs::ForgetString(arena, first);
  EXPECT_EQ(2 * text.size(), arena.SizeInBytes());
  irs::ForgetString(arena, second);
  EXPECT_EQ(text.size(), arena.SizeInBytes());
}

TEST(TrackedTest, ArenaMapOverStringsKeepsOneCopyOfAKey) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  irs::ArenaFlatHashMap<duckdb::string_t, uint32_t> ids{arena};
  const std::string key(40, 'k');
  EXPECT_TRUE(irs::EmplaceString(ids, arena, std::string_view{key}, 1U).second);
  const auto stored = arena.SizeInBytes();
  const auto [it, inserted] =
    irs::EmplaceString(ids, arena, std::string_view{key}, 2U);
  EXPECT_FALSE(inserted);
  EXPECT_EQ(1, it->second);
  EXPECT_EQ(stored, arena.SizeInBytes());
  EXPECT_TRUE(ids.contains(std::string_view{key}));
  EXPECT_TRUE(
    ids.contains(irs::ViewCast<irs::byte_type>(std::string_view{key})));
}

TEST(TrackedTest, ArenaMemoryIsPoisonedAfterRewind) {
#ifndef ABSL_HAVE_ADDRESS_SANITIZER
  GTEST_SKIP();
#endif
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  auto* p = static_cast<volatile char*>(arena.Allocate(64));
  arena.Rewind();
  EXPECT_DEATH(p[0] = 1, "use-after-poison");
}

TEST(TrackedTest, ArenaRewindKeepsOnlyItsLargestChunk) {
  irs::LocalBudget arena_budget;
  irs::ArenaAllocator arena{arena_budget};
  for (int i = 0; i != 64; ++i) {
    arena.AllocateAligned(1024, 8);
  }
  EXPECT_EQ(64 * 1024, arena.SizeInBytes());
  const auto chunks = arena.AllocationSize();
  arena.Rewind();
  EXPECT_EQ(0, arena.SizeInBytes());
  EXPECT_EQ(0, arena.AllocationSize());
  arena.AllocateAligned(8, 8);
  const auto kept = arena.AllocationSize();
  EXPECT_LT(32 * 1024, kept);
  EXPECT_GT(chunks, kept);
  arena.AllocateAligned(kept / 2, 8);
  EXPECT_EQ(kept, arena.AllocationSize());
}

TEST(TrackedTest, ArenaRewindFreesAnOversizedChunk) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget;
    irs::ArenaAllocator arena{arena_budget};
    arena.AllocateAligned(32 * kMiB, 8);
    EXPECT_LE(base + static_cast<int64_t>(32 * kMiB), TrackedMemory());
    arena.Rewind();
    EXPECT_EQ(0, arena.AllocationSize());
    arena.AllocateAligned(8, 8);
    EXPECT_EQ(8, arena.SizeInBytes());
    EXPECT_GT(kMiB, arena.AllocationSize());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ArenaOverTheLimitThrowsAndKeepsItsData) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget;
    irs::ArenaAllocator arena{arena_budget};
    auto* kept = static_cast<char*>(arena.AllocateAligned(64, 8));
    std::memset(kept, 'k', 64);
    {
      MemoryLimit limit{16 * kMiB};
      EXPECT_THROW(arena.AllocateAligned(1024 * kMiB, 8),
                   duckdb::OutOfMemoryException);
    }
    EXPECT_EQ(64, arena.SizeInBytes());
    EXPECT_EQ(std::string(64, 'k'), (std::string_view{kept, 64}));
    arena.AllocateAligned(8, 8);
    EXPECT_EQ(72, arena.SizeInBytes());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, StringChargesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::TrackedString text{irs::TrackedAllocator<>{budget}};
    text.reserve(kMiB);
    EXPECT_LE(base + static_cast<int64_t>(kMiB), TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, DuckAllocatorChargesItsAllocations) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    auto allocator = irs::DuckAllocator(irs::TrackedAllocator<>{budget});
    auto* data = allocator.AllocateData(kMiB / 2);
    EXPECT_EQ(base + kMiB / 2, TrackedMemory());
    data = allocator.ReallocateData(data, kMiB / 2, 2 * kMiB);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    data = allocator.ReallocateData(data, 2 * kMiB, kMiB / 4);
    allocator.FreeData(data, kMiB / 4);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, DuckAllocatorOverTheLimitThrows) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    auto allocator = irs::DuckAllocator(irs::TrackedAllocator<>{budget});
    MemoryLimit limit{16 * kMiB};
    EXPECT_THROW(allocator.AllocateData(1024 * kMiB),
                 duckdb::OutOfMemoryException);
    duckdb::idx_t size = kMiB;
    auto* data = allocator.AllocateData(size);
    absl::Cleanup release = [&] { allocator.FreeData(data, size); };
    EXPECT_THROW(
      {
        data = allocator.ReallocateData(data, size, 1024 * kMiB);
        size = 1024 * kMiB;
      },
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, AFailedAllocationGivesBackTheReserveItTook) {
  constexpr size_t kHuge = size_t{1} << 47;
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    MemoryLimit limit{2 * kHuge};
    auto allocator = irs::DuckAllocator(irs::TrackedAllocator<>{budget});
    EXPECT_THROW(allocator.AllocateData(kHuge), duckdb::OutOfMemoryException);
    EXPECT_EQ(base, TrackedMemory());
    duckdb::idx_t size = kMiB / 2;
    auto* data = allocator.AllocateData(size);
    absl::Cleanup release = [&] { allocator.FreeData(data, size); };
    EXPECT_THROW(data = allocator.ReallocateData(data, size, kHuge),
                 duckdb::OutOfMemoryException);
    EXPECT_EQ(base + size, TrackedMemory());
    irs::TrackedVector<uint8_t> values{irs::TrackedAllocator<>{budget}};
    EXPECT_THROW(values.reserve(kHuge), std::bad_alloc);
    EXPECT_EQ(base + size, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, FreeGivesBackTheReserveOnlyPastTwoSteps) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::TrackedVector<uint8_t> kept{irs::TrackedAllocator<>{budget}};
    kept.reserve(kMiB / 8);
    {
      irs::TrackedVector<uint8_t> large{irs::TrackedAllocator<>{budget}};
      large.reserve(2 * kMiB);
    }
    EXPECT_EQ(base + 2 * kMiB + kMiB / 8, TrackedMemory());
    {
      irs::TrackedVector<uint8_t> larger{irs::TrackedAllocator<>{budget}};
      larger.reserve(2 * kMiB + 1);
      EXPECT_EQ(base + 3 * kMiB + kMiB / 8, TrackedMemory());
    }
    EXPECT_EQ(base + kMiB / 8, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrimGivesBackTheSpare) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::TrackedVector<uint8_t> kept{irs::TrackedAllocator<>{budget}};
    kept.reserve(kMiB);
    {
      irs::TrackedVector<uint8_t> large{irs::TrackedAllocator<>{budget}};
      large.reserve(2 * kMiB);
    }
    EXPECT_EQ(base + 3 * kMiB, TrackedMemory());
    budget.Trim();
    EXPECT_EQ(base + kMiB, TrackedMemory());
    budget.Trim();
    EXPECT_EQ(base + kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, MultiTermCollectorChargesItsTerms) {
  constexpr uint32_t kTerms = 1 << 16;
  const auto base = TrackedMemory();
  {
    const irs::BM25 scorer;
    irs::LocalBudget stats_budget;
    irs::StatsArena stats{stats_budget};
    irs::MultiTermCollector collector{&scorer, stats, 2};
    const auto empty = TrackedMemory();
    for (uint32_t i = 0; i != kTerms; ++i) {
      const auto term = absl::StrCat("term", i);
      collector.Collect(i % 2,
                        irs::ViewCast<irs::byte_type>(std::string_view{term}),
                        {.docs_count = 1});
    }
    EXPECT_LE(
      empty + static_cast<int64_t>(kTerms * (irs::StatsSlot(&scorer) + 4)),
      TrackedMemory());
    collector.Finish(stats);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, MultiTermCollectorOverTheLimitKeepsWhatItCollected) {
  const auto base = TrackedMemory();
  {
    const irs::BM25 scorer;
    irs::LocalBudget stats_budget;
    irs::StatsArena stats{stats_budget};
    irs::MultiTermCollector collector{&scorer, stats, 1};
    const std::string prefix(1024, 'x');
    uint32_t collected = 0;
    const auto fill = [&] {
      for (;; ++collected) {
        const auto term = absl::StrCat(prefix, collected);
        collector.Collect(0,
                          irs::ViewCast<irs::byte_type>(std::string_view{term}),
                          {.docs_count = 1});
      }
    };
    {
      MemoryLimit limit{16 * kMiB};
      EXPECT_THROW(fill(), duckdb::OutOfMemoryException);
    }
    EXPECT_LT(0, collected);
    collector.Finish(stats);
    uint32_t visited = 0;
    collector.VisitTerms([&](irs::bytes_view term,
                             const irs::TermCollector& counts,
                             const irs::byte_type*) {
      EXPECT_TRUE(term.starts_with(
        irs::ViewCast<irs::byte_type>(std::string_view{prefix})));
      EXPECT_EQ(1, counts.docs_with_term);
      ++visited;
    });
    EXPECT_EQ(collected, visited);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrackedHugePageVectorChargesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::TrackedHugePageVector<uint8_t> values(4 * kMiB,
                                               irs::TrackedAllocator<>{budget});
    EXPECT_EQ(base + 4 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, AllocationOverTheLimitThrows) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    MemoryLimit limit{16 * kMiB};
    irs::TrackedVector<uint8_t> values{irs::TrackedAllocator<>{budget}};
    EXPECT_THROW(values.reserve(1024 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(0, values.capacity());
    EXPECT_EQ(base, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetedVectorDrawsFromItsBudget) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    {
      irs::TrackedVector<uint8_t> warm{irs::TrackedAllocator<>{budget}};
      warm.reserve(2 * kMiB);
    }
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    {
      irs::TrackedVector<uint64_t> values{
        irs::TrackedAllocator<uint64_t>{budget}};
      values.reserve(kMiB / 8);
      EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
      irs::TrackedVector<uint64_t> moved{std::move(values)};
      EXPECT_EQ(irs::BudgetRef{budget}, moved.get_allocator().Budget());
      irs::TrackedVector<uint64_t> copied{moved};
      EXPECT_EQ(irs::BudgetRef{budget}, copied.get_allocator().Budget());
    }
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetOverflowChargesThePool) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    budget.Charge(2 * kMiB);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    budget.Free(2 * kMiB);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetChargesItsSessionOnlyForWhatItHolds) {
  const auto base = TrackedMemory();
  irs::SharedBudget session{irs::SharedBudget::kUnlimited - 1};
  {
    irs::LocalBudget budget{session};
    budget.Charge(2 * kMiB);
    EXPECT_EQ(2 * kMiB, session.Used());
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    budget.Free(2 * kMiB);
    EXPECT_EQ(2 * kMiB, session.Used());
    budget.Charge(20 * kMiB);
    budget.Free(20 * kMiB);
    EXPECT_EQ(0, session.Used());
    budget.Charge(kMiB);
    EXPECT_EQ(kMiB, session.Used());
    budget.Free(kMiB);
  }
  EXPECT_EQ(0, session.Used());
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, MovedBudgetTakesOverWhatItHolds) {
  const auto base = TrackedMemory();
  irs::SharedBudget session{irs::SharedBudget::kUnlimited - 1};
  {
    irs::LocalBudget moved{session};
    {
      irs::LocalBudget budget{session};
      budget.Charge(3 * kMiB);
      moved = std::move(budget);
    }
    EXPECT_EQ(3 * kMiB, session.Used());
    irs::LocalBudget taken{std::move(moved)};
    EXPECT_EQ(3 * kMiB, session.Used());
    taken.Free(3 * kMiB);
    taken.Trim();
    EXPECT_EQ(0, session.Used());
    taken.Charge(kMiB);
    irs::LocalBudget replaced{session};
    replaced.Charge(2 * kMiB);
    replaced.Free(2 * kMiB);
    EXPECT_EQ(3 * kMiB, session.Used());
    taken.Free(kMiB);
    replaced = std::move(taken);
    EXPECT_EQ(kMiB, session.Used());
  }
  EXPECT_EQ(0, session.Used());
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, SessionRefusesPastItsLimit) {
  const auto base = TrackedMemory();
  {
    irs::SharedBudget session{kMiB};
    irs::LocalBudget budget{session};
    budget.Charge(kMiB);
    EXPECT_THROW(budget.Charge(1), duckdb::OutOfMemoryException);
    EXPECT_EQ(kMiB, session.Used());
    EXPECT_THROW(session.Admit(1), duckdb::OutOfMemoryException);
    session.SetLimit(2 * kMiB);
    budget.Charge(kMiB);
    EXPECT_EQ(2 * kMiB, session.Used());
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    budget.Free(2 * kMiB);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrackedUniquePtrGivesItsBytesBackToItsBudget) {
  struct Base {
    virtual ~Base() = default;
  };
  struct Derived final : Base {
    std::array<char, 1000> bytes{};
  };
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    irs::TrackedUniquePtr<Base> object = irs::MakeTrackedUnique<Derived>(alloc);
    EXPECT_EQ(base + sizeof(Derived), TrackedMemory());
    auto other = irs::MakeTrackedUnique<Derived>(alloc);
    EXPECT_EQ(base + 2 * sizeof(Derived), TrackedMemory());
    object = std::move(other);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetGrowsItsReserveByWhatItHoldsUpToAStep) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    budget.Charge(kMiB / 8);
    EXPECT_EQ(base + kMiB / 8, TrackedMemory());
    budget.Charge(1);
    EXPECT_EQ(base + kMiB / 4, TrackedMemory());
    budget.Charge(31 * kMiB / 8);
    EXPECT_EQ(base + 4 * kMiB + 1, TrackedMemory());
    budget.Charge(1);
    EXPECT_EQ(base + 5 * kMiB + 1, TrackedMemory());
    budget.Free(4 * kMiB + 2);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetTakesOnlyItsShortfallAtTheLimit) {
  irs::SharedBudget session{2 * kMiB};
  {
    irs::LocalBudget budget{session};
    budget.Charge(3 * kMiB / 2);
    budget.Charge(kMiB / 2);
    EXPECT_EQ(2 * kMiB, session.Used());
    EXPECT_THROW(budget.Charge(1), duckdb::OutOfMemoryException);
    EXPECT_EQ(2 * kMiB, session.Used());
    budget.Free(2 * kMiB);
  }
  EXPECT_EQ(0, session.Used());
}

TEST(TrackedTest, HashSetSurvivesAFailedGrowth) {
  irs::LocalBudget budget;
  absl::flat_hash_set<uint64_t, absl::Hash<uint64_t>, std::equal_to<>,
                      irs::TrackedAllocator<uint64_t>>
    set{irs::TrackedAllocator<uint64_t>{budget}};
  {
    MemoryLimit limit{0};
    EXPECT_THROW(set.reserve(kMiB), duckdb::OutOfMemoryException);
  }
  for (uint64_t i = 0; i < 1000; ++i) {
    set.insert(i);
  }
  {
    MemoryLimit limit{0};
    EXPECT_THROW(set.reserve(kMiB), duckdb::OutOfMemoryException);
  }
  ASSERT_EQ(1000, set.size());
  for (uint64_t i = 0; i < 1000; ++i) {
    EXPECT_TRUE(set.contains(i));
  }
}

TEST(TrackedTest, BudgetedAllocationPassesAtTheLimit) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::LocalBudget empty;
    {
      irs::TrackedVector<uint8_t> warm{irs::TrackedAllocator<>{budget}};
      warm.reserve(2 * kMiB);
    }
    MemoryLimit limit{0};
    EXPECT_THROW(empty.Charge(kMiB), duckdb::OutOfMemoryException);
    EXPECT_THROW(budget.Charge(16 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    irs::TrackedVector<uint64_t> array(kMiB / 8,
                                       irs::TrackedAllocator<uint64_t>{budget});
    auto allocator = irs::DuckAllocator(irs::TrackedAllocator<>{budget});
    auto* data = allocator.AllocateData(kMiB / 2);
    allocator.FreeData(data, kMiB / 2);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, MallocChargesItsBudget) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    auto* p = irs::TrackedMalloc(alloc, kMiB);
    ASSERT_NE(nullptr, p);
    EXPECT_LE(base + static_cast<int64_t>(kMiB), TrackedMemory());
    irs::TrackedFree(alloc, p);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, MallocOverTheLimitReturnsNull) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    MemoryLimit limit{16 * kMiB};
    EXPECT_EQ(nullptr,
              irs::TrackedMalloc(irs::TrackedAllocator<>{budget}, 1024 * kMiB));
    EXPECT_EQ(base, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

std::vector<std::string> Texts(size_t count, size_t length) {
  constexpr std::string_view kWords[]{
    "error ", "warn ", "user=", "id=", "/api/", "GET ", "POST ", "ok "};
  std::mt19937_64 rng{7};
  std::vector<std::string> texts;
  texts.reserve(count);
  for (size_t i = 0; i != count; ++i) {
    std::string text;
    while (text.size() < length) {
      absl::StrAppend(&text, kWords[rng() % std::size(kWords)], rng() % 100000);
    }
    texts.push_back(std::move(text));
  }
  return texts;
}

TEST(TrackedTest, Lz4HighCompressionStateIsCharged) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::codecs::Lz4::Compressor compressor{irs::TrackedAllocator<>{budget},
                                            LZ4HC_CLEVEL_DEFAULT};
    EXPECT_LE(base + static_cast<int64_t>(sizeof(LZ4_streamHC_t)),
              TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ZstdContextChargesItsWorkspace) {
  const auto raw = absl::StrJoin(Texts(1024, 64), "");
  std::string out(irs::codecs::Zstd::Bound(raw.size()), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::codecs::Zstd::Compressor compressor{irs::TrackedAllocator<>{budget},
                                             3};
    compressor.Compress(raw.data(), raw.size(), out.data(), out.size());
    EXPECT_LT(base, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ZstdOverTheLimitThrowsOutOfMemory) {
  const auto raw = absl::StrJoin(Texts(16 * 1024, 64), "");
  std::string out(irs::codecs::Zstd::Bound(raw.size()), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::codecs::Zstd::Compressor compressor{irs::TrackedAllocator<>{budget},
                                             19};
    MemoryLimit limit{kMiB / 4};
    EXPECT_THROW(
      compressor.Compress(raw.data(), raw.size(), out.data(), out.size()),
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, KMeansOverTheLimitThrows) {
  constexpr uint32_t kDim = 64;
  constexpr uint32_t kClusters = 64;
  constexpr size_t kRows = 32 * 1024;
  std::mt19937_64 rng{11};
  std::uniform_real_distribution<float> value{-1.f, 1.f};
  std::vector<float> data(kRows * kDim);
  for (auto& v : data) {
    v = value(rng);
  }
  const auto base = TrackedMemory();
  for (const auto algo :
       {irs::ClusteringAlgo::FlatSuperKMeans, irs::ClusteringAlgo::Lloyd}) {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    EXPECT_EQ(kClusters * kDim,
              irs::TrainCentroids(alloc, irs::VectorMetric::L2Sqr, data.data(),
                                  kRows, kClusters, kDim, 1, 2, 1, algo)
                .size());
    MemoryLimit limit{kMiB / 4};
    EXPECT_THROW(
      irs::TrainCentroids(alloc, irs::VectorMetric::L2Sqr, data.data(), kRows,
                          kClusters, kDim, 1, 2, 1, algo),
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, CentroidAssignmentOverTheLimitThrows) {
  constexpr uint32_t kDim = 32;
  constexpr size_t kClusters = 16;
  constexpr size_t kRows = 256 * 1024;
  std::mt19937_64 rng{7};
  std::uniform_real_distribution<float> value{-1.f, 1.f};
  std::vector<float> data(kRows * kDim);
  for (auto& v : data) {
    v = value(rng);
  }
  const std::vector<float> centroids(data.begin(),
                                     data.begin() + kClusters * kDim);
  std::vector<size_t> ids(kRows);
  const auto assign = [&] {
    irs::LocalBudget budget;
    irs::AssignNearestGrouped(irs::TrackedAllocator<>{budget},
                              irs::VectorMetric::L2Sqr, centroids, kDim, data,
                              ids);
  };
  const auto base = TrackedMemory();
  assign();
  EXPECT_TRUE(absl::c_all_of(ids, [](size_t id) { return id < kClusters; }));
  {
    MemoryLimit limit{kMiB};
    EXPECT_THROW(assign(), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, PcaTrainingOverTheLimitThrows) {
  constexpr uint32_t kDim = 256;
  constexpr size_t kRows = 2048;
  std::mt19937_64 rng{5};
  std::uniform_real_distribution<float> value{-1.f, 1.f};
  std::vector<float> data(kRows * kDim);
  for (auto& v : data) {
    v = value(rng);
  }
  const auto train = [&] {
    irs::LocalBudget budget;
    return irs::TrainPcaRotation(irs::TrackedAllocator<>{budget}, data.data(),
                                 kRows, kDim)
      .size();
  };
  const auto base = TrackedMemory();
  EXPECT_EQ(size_t{kDim} * kDim, train());
  {
    MemoryLimit limit{kMiB / 4};
    EXPECT_THROW(train(), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TopKTreeIsCharged) {
  std::vector<irs::ScoreDoc> hits(size_t{1} << 20);
  std::atomic<irs::score_t> threshold{
    std::numeric_limits<irs::score_t>::lowest()};
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::LoserScoreCollector collector{threshold, hits,
                                             irs::TrackedAllocator<>{budget}};
    EXPECT_GE(TrackedMemory() - base,
              static_cast<int64_t>(hits.size() * sizeof(uint64_t)));
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, AnnFloorOverTheLimitThrows) {
  constexpr uint32_t kSlots = uint32_t{1} << 20;
  constexpr auto kSeed = std::numeric_limits<irs::score_t>::lowest();
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::ann::SharedFloor floor{kSlots, kSeed,
                                      irs::TrackedAllocator<>{budget}};
    EXPECT_GE(TrackedMemory() - base,
              static_cast<int64_t>(2 * size_t{kSlots} * sizeof(irs::score_t)));
  }
  EXPECT_EQ(base, TrackedMemory());
  {
    MemoryLimit limit{kMiB};
    irs::LocalBudget budget;
    EXPECT_THROW(
      (irs::ann::SharedFloor{kSlots, kSeed, irs::TrackedAllocator<>{budget}}),
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, PhraseExpansionOverTheLimitThrows) {
  constexpr size_t kTerms = 64 * 1024;
  irs::ByPhraseOptions phrase;
  phrase.push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  phrase.push_back<irs::ByPrefixOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"expanded"});
  const auto expand = [&](irs::ArenaAllocator& arena) {
    const std::span terms{arena.Allocate<duckdb::string_t>(kTerms), kTerms};
    for (size_t i = 0; i != kTerms; ++i) {
      terms[i] = irs::ArenaString(
        arena, absl::StrCat("expanded_with_a_long_suffix_", i));
    }
    const std::span expanded{
      arena.Allocate<std::span<const duckdb::string_t>>(2), 2};
    expanded[0] = {};
    expanded[1] = terms;
    return irs::ExpandedTerms{expanded};
  };
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget;
    irs::ArenaAllocator arena{arena_budget};
    const auto expanded = expand(arena);
    const auto before = TrackedMemory();
    const irs::CompiledPhrase compiled{arena, phrase, expanded, {}};
    EXPECT_EQ(kTerms + 1, compiled.accept.Size());
    EXPECT_GT(TrackedMemory(), before);
  }
  EXPECT_EQ(base, TrackedMemory());
  {
    irs::LocalBudget terms_budget;
    irs::ArenaAllocator terms{terms_budget};
    const auto expanded = expand(terms);
    MemoryLimit limit{kMiB / 4};
    irs::LocalBudget arena_budget;
    irs::ArenaAllocator arena{arena_budget};
    EXPECT_THROW((irs::CompiledPhrase{arena, phrase, expanded, {}}),
                 duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, DictionaryTrainingOverTheLimitThrows) {
  const auto texts = Texts(16 * 1024, 64);
  const auto frames = absl::StrJoin(texts, "");
  std::vector<size_t> sizes;
  sizes.reserve(texts.size());
  for (const auto& text : texts) {
    sizes.push_back(text.size());
  }
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::codecs::Lz4::Compressor compressor{irs::TrackedAllocator<>{budget}, 0};
    EXPECT_TRUE(compressor.Train(frames, sizes));
  }
  {
    irs::LocalBudget budget;
    irs::codecs::Lz4::Compressor compressor{irs::TrackedAllocator<>{budget}, 0};
    MemoryLimit limit{kMiB / 8};
    EXPECT_THROW(compressor.Train(frames, sizes), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TextColumnCompressionOverTheLimitThrows) {
  auto& db = irs::DuckDBEngine::Instance().instance();
  tests::IndexDir dir{db, TestEnv::MemoryRoot()};
  const auto texts = Texts(64 * 1024, 64);
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::ColWriter writer{db, dir.Tracker("seg"),
                          irs::TrackedAllocator<>{budget}};
    auto& column = writer.OpenColumn(1, duckdb::LogicalType::VARCHAR);
    for (size_t at = 0; at < texts.size(); at += STANDARD_VECTOR_SIZE) {
      const auto take = static_cast<duckdb::idx_t>(
        std::min<size_t>(STANDARD_VECTOR_SIZE, texts.size() - at));
      duckdb::Vector batch{duckdb::LogicalType::VARCHAR, take};
      auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(batch);
      for (duckdb::idx_t i = 0; i != take; ++i) {
        const auto& text = texts[at + i];
        data[i] =
          duckdb::string_t{text.data(), static_cast<uint32_t>(text.size())};
      }
      duckdb::FlatVector::SetSize(batch, take);
      column.Append(batch, take);
    }
    MemoryLimit limit{kMiB};
    EXPECT_THROW(writer.Commit(0), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, FlatRowsKeepTheirRowsInOneChargedArray) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::containers::FlatRows<uint32_t> rows{irs::TrackedAllocator<>{budget}};
    rows.Push(1);
    rows.Push(2);
    rows.CloseRow();
    rows.CloseRow();
    const auto third = rows.AppendRow(3);
    std::iota(third.begin(), third.end(), 10);
    ASSERT_EQ(3U, rows.size());
    EXPECT_EQ((std::vector<uint32_t>{1, 2}),
              (std::vector<uint32_t>{rows[0].begin(), rows[0].end()}));
    EXPECT_TRUE(rows[1].empty());
    EXPECT_EQ((std::vector<uint32_t>{10, 11, 12}),
              (std::vector<uint32_t>{rows[2].begin(), rows[2].end()}));
    EXPECT_EQ(2U, rows.Begin(2));
    EXPECT_EQ(5U, rows.Values().size());
    EXPECT_LT(base, TrackedMemory());
    rows.clear();
    EXPECT_TRUE(rows.empty());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrackedBufferGrowsThroughItsOwnersAllocator) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    irs::containers::TrackedBuffer<std::unique_ptr<int>> row;
    EXPECT_EQ(base, TrackedMemory());
    for (int i = 0; i != 100; ++i) {
      row.emplace_back(alloc, std::make_unique<int>(i));
    }
    ASSERT_EQ(100U, row.size());
    for (int i = 0; i != 100; ++i) {
      EXPECT_EQ(i, *row[i]);
    }
    EXPECT_LE(base + static_cast<int64_t>(100 * sizeof(std::unique_ptr<int>)),
              TrackedMemory());
    irs::containers::TrackedBuffer<std::unique_ptr<int>> moved{std::move(row)};
    EXPECT_TRUE(row.empty());
    EXPECT_EQ(99, *moved.back());
    moved.clear();
    EXPECT_TRUE(moved.empty());
    moved.Free(alloc);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrackedBufferOverwriteReusesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    irs::containers::TrackedBuffer<char> row;
    const auto write = [&](std::string_view text) {
      row.Overwrite(alloc, text.size() + 8, [&](char* p) {
        std::memcpy(p, text.data(), text.size());
        return text.size();
      });
      return std::string_view{row.data(), row.size()};
    };
    EXPECT_EQ("a value longer than twenty-two bytes",
              write("a value longer than twenty-two bytes"));
    const auto capacity = row.capacity();
    const auto* data = row.data();
    EXPECT_LE(base + static_cast<int64_t>(capacity), TrackedMemory());
    EXPECT_EQ("short", write("short"));
    EXPECT_EQ(capacity, row.capacity());
    EXPECT_EQ(data, row.data());
    const std::string longer(3 * capacity, 'x');
    EXPECT_EQ(longer, write(longer));
    EXPECT_LE(longer.size() + 8, row.capacity());
    EXPECT_THROW(row.Overwrite(alloc, size_t{1} << 33, [](char*) { return 0; }),
                 duckdb::OutOfMemoryException);
    EXPECT_EQ(longer, std::string_view(row.data(), row.size()));
    row.Free(alloc);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrackedOwnedPtrFreesThroughItsElementsAllocator) {
  struct Owner {
    explicit Owner(irs::TrackedAllocator<> alloc) : values(1024, alloc) {}

    irs::TrackedAllocator<> get_allocator() const noexcept {
      return values.get_allocator();
    }

    irs::TrackedVector<uint64_t> values;
  };
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    auto first = irs::MakeTrackedOwned<Owner>(alloc, alloc);
    auto second = irs::MakeTrackedOwned<Owner>(alloc, alloc);
    static_assert(sizeof(irs::TrackedOwnedPtr<Owner>) == sizeof(Owner*));
    EXPECT_LE(base + static_cast<int64_t>(2 * (sizeof(Owner) + 8 * 1024)),
              TrackedMemory());
    first.reset();
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, OwnerFreesTheElementsItKeepsByPointer) {
  struct Element {
    std::array<uint64_t, 64> values{};
  };
  const auto base = TrackedMemory();
  {
    const irs::TrackedAllocator<> alloc{irs::gRootBudget};
    irs::containers::TrackedBuffer<Element*> elements;
    for (size_t i = 0; i != 3; ++i) {
      irs::containers::EmplaceTracked<Element>(elements, alloc);
    }
    EXPECT_LE(base + static_cast<int64_t>(3 * sizeof(Element)),
              TrackedMemory());
    {
      MemoryLimit limit{0};
      EXPECT_THROW(irs::containers::EmplaceTracked<Element>(elements, alloc),
                   duckdb::OutOfMemoryException);
    }
    EXPECT_EQ(3U, elements.size());
    irs::containers::FreeTracked(elements, alloc);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, RootCountedObjectsChargeTheirMostDerivedSize) {
  struct Base : irs::RootCounted {
    virtual ~Base() = default;
  };
  struct Derived final : Base {
    std::array<uint64_t, 64> values{};
  };
  struct alignas(128) Aligned final : Base {
    uint64_t value = 0;
  };
  const auto base = TrackedMemory();
  {
    std::unique_ptr<Base> derived = std::make_unique<Derived>();
    EXPECT_EQ(base + static_cast<int64_t>(sizeof(Derived)), TrackedMemory());
    std::unique_ptr<Base> aligned = std::make_unique<Aligned>();
    EXPECT_EQ(0U,
              reinterpret_cast<uintptr_t>(aligned.get()) % alignof(Aligned));
    EXPECT_EQ(base + static_cast<int64_t>(sizeof(Derived) + sizeof(Aligned)),
              TrackedMemory());
    derived.reset();
    EXPECT_EQ(base + static_cast<int64_t>(sizeof(Aligned)), TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, RootSharedObjectsChargeObjectAndControlBlock) {
  using Values = std::array<uint64_t, 64>;
  const auto base = TrackedMemory();
  {
    auto shared = irs::MakeRootShared<const Values>();
    EXPECT_LT(base + static_cast<int64_t>(sizeof(Values)), TrackedMemory());
    const auto charged = TrackedMemory();
    auto copy = shared;
    shared.reset();
    EXPECT_EQ(charged, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

}  // namespace
