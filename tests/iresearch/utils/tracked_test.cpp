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
#include <absl/container/flat_hash_map.h>
#include <absl/container/flat_hash_set.h>
#include <absl/container/node_hash_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <lz4hc.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cstdint>
#include <cstring>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/types/value_map.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/formats/column/codecs/bytes/lz4.hpp>
#include <iresearch/formats/column/codecs/bytes/zstd.hpp>
#include <iresearch/formats/column/codecs/dictionary_cache.hpp>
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
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/utils/arena_allocator.hpp>
#include <iresearch/utils/containers/bitset.hpp>
#include <iresearch/utils/containers/fixed.hpp>
#include <iresearch/utils/containers/flat_rows.hpp>
#include <iresearch/utils/containers/stable_vector.hpp>
#include <iresearch/utils/containers/tracked_buffer.hpp>
#include <iresearch/utils/containers/tracked_strings.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/huge_page_allocator.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/regexp_ngram.hpp>
#include <iresearch/utils/tracked.hpp>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "test_resources.hpp"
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

struct TrackedTest : ::testing::Test {
  void SetUp() final {
    irs::DuckDBEngine::Instance()
      .instance()
      .GetObjectCache()
      .EvictToReduceMemory(std::numeric_limits<duckdb::idx_t>::max());
  }
};

struct Logged {
  ~Logged() { log->push_back(id); }

  std::vector<int>* log;
  int id;
};

struct Plain {
  int64_t value;
};

template<typename Allocator, typename... Args>
concept ConstructsItself =
  requires(Allocator alloc, typename Allocator::value_type* p, Args&&... args) {
    alloc.construct(p, std::forward<Args>(args)...);
  };

TEST_F(TrackedTest, VectorChargesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::TrackedVector<uint64_t> values{irs::TrackedAllocator<>{budget}};
    values.reserve(kMiB);
    EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ScratchVectorConstructsOnlyTheElementsItAdds) {
  using Scratch = irs::TrackedScratchVector<uint32_t>::allocator_type;
  using Vector = irs::TrackedVector<uint32_t>::allocator_type;
  static_assert(ConstructsItself<Scratch>);
  static_assert(!ConstructsItself<Scratch, uint32_t>);
  static_assert(!ConstructsItself<Vector>);
  static_assert(!ConstructsItself<Vector, uint32_t>);

  irs::LocalBudget budget{TestAccount()};
  {
    irs::TrackedScratchVector<uint32_t> values{irs::TrackedAllocator<>{budget}};
    for (uint32_t i = 0; i != 1000; ++i) {
      values.push_back(i);
    }
    values.resize(100'000);
    for (uint32_t i = 0; i != 1000; ++i) {
      ASSERT_EQ(values[i], i);
    }
  }
}

TEST_F(TrackedTest, BitsetChargesItsWords) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::bitset bits{8 * kMiB, irs::TrackedAllocator<>{budget}};
    EXPECT_EQ(base + kMiB, TrackedMemory());
    bits.reset(16 * kMiB);
    budget.Trim();
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, RegexpChargesItsProgramAndDfaStates) {
  const auto base = TrackedMemory();
  {
    const re2::RE2 re{
      "(ab|cd)+[0-9]{2,}x",
      irs::RegexpOptions(irs::RegexpSyntax::Perl, false, TestAccount())};
    ASSERT_TRUE(re.ok());
    const auto compiled = TrackedMemory();
    EXPECT_LT(base, compiled);
    EXPECT_TRUE(re2::RE2::PartialMatch("zzabcdab123x", re));
    EXPECT_LT(compiled, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ArrayChargesItsSizeAndDestroysItsElements) {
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
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, QueriesAndPlansChargePerArenaBlock) {
  const auto& segment = irs::SegmentView::Empty();
  const auto base = TrackedMemory();
  {
    irs::LocalBudget memory_budget{TestAccount()};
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

TEST_F(TrackedTest, ReplanningAfterRewindChargesNothing) {
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  const auto reader = BuildTermIndex(dir, 3000);
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0];

  const irs::BM25 scorer;
  irs::ByTerm filter{TestAccount()};
  *filter.mutable_field_id() = kName;
  filter.mutable_options()->term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  irs::LocalBudget stats_budget{TestAccount()};
  irs::StatsArena stats{stats_budget};
  irs::PreparedCollector collector{filter, scorer, stats, 1};
  irs::LocalBudget memory_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaOwnersDestroyTheirObjectsAndRewindRunsNothing) {
  std::vector<int> log;
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaOwnersDieBeforeTheirArenas) {
  std::vector<int> log;
  {
    irs::LocalBudget memory_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaObjectsTakeOnlyTheirOwnSize) {
  static_assert(std::is_trivially_destructible_v<Plain>);
  static_assert(!std::is_trivially_destructible_v<Logged>);
  static_assert(sizeof(irs::ArenaUniquePtr<Logged>) == sizeof(Logged*));
  std::vector<int> log;
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaOwnerOfABaseDestroysTheDerivedObject) {
  struct Base {
    virtual ~Base() = default;
  };
  struct Derived final : Base {
    explicit Derived(std::vector<int>* log) : log{log} {}
    ~Derived() final { log->push_back(1); }

    std::vector<int>* log;
  };
  std::vector<int> log;
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  {
    const irs::ArenaUniquePtr<Base> base =
      irs::MakeArenaUnique<Derived>(arena, &log);
    EXPECT_TRUE(log.empty());
  }
  EXPECT_EQ((std::vector<int>{1}), log);
}

TEST_F(TrackedTest, ArenaGivesBackOnlyItsNewestAllocation) {
  irs::LocalBudget arena_budget{TestAccount()};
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
  arena.Shrink(older, 2 * sizeof(uint64_t), 0);
  EXPECT_EQ(3 * sizeof(uint64_t), arena.SizeInBytes());
}

TEST_F(TrackedTest, ArenaAppenderGrowsInPlaceWhileNewest) {
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaAppenderFinishGivesBackSpareCapacityWhileNewest) {
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, FixedOnArenaDestroysItsElements) {
  static_assert(
    !std::is_trivially_destructible_v<irs::containers::Fixed<Logged>>);
  std::vector<int> log;
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaAlignsOverAlignedObjects) {
  struct alignas(64) Wide {
    uint8_t bytes[64];
  };
  irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaResizesOnlyItsNewestAllocationInPlace) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto* first = reinterpret_cast<char*>(arena.AllocateAligned(16, 8));
  EXPECT_EQ(static_cast<void*>(first), arena.Reallocate(first, 16, 64, 8));
  EXPECT_EQ(64, arena.SizeInBytes());
  EXPECT_EQ(static_cast<void*>(first), arena.Reallocate(first, 64, 32, 8));
  EXPECT_EQ(32, arena.SizeInBytes());
  std::memset(first, 'a', 32);
  arena.AllocateAligned(8, 8);
  EXPECT_EQ(static_cast<void*>(first), arena.Reallocate(first, 32, 16, 8));
  EXPECT_EQ(40, arena.SizeInBytes());
  arena.Shrink(first, 32, 0);
  EXPECT_EQ(40, arena.SizeInBytes());
  auto* moved = reinterpret_cast<char*>(arena.Reallocate(first, 32, 128, 8));
  EXPECT_NE(first, moved);
  EXPECT_EQ(std::string(32, 'a'), (std::string_view{moved, 32}));
  EXPECT_EQ(168, arena.SizeInBytes());
  arena.Shrink(moved, 128, 32);
  EXPECT_EQ(72, arena.SizeInBytes());
}

TEST_F(TrackedTest, ArenaAlignsOnlyWhatAsksForIt) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto* first = reinterpret_cast<char*>(arena.Allocate(3));
  auto* second = reinterpret_cast<char*>(arena.Allocate(5));
  EXPECT_EQ(first + 3, second);
  auto* aligned = reinterpret_cast<char*>(arena.AllocateAligned(8, 8));
  EXPECT_EQ(0, reinterpret_cast<uintptr_t>(aligned) % 8);
  EXPECT_EQ(16, arena.SizeInBytes());
  EXPECT_EQ(aligned + 8, arena.Allocate<char>(1));
}

TEST_F(TrackedTest, ArenaLargeAllocationKeepsTheCurrentChunk) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto* first = arena.Allocate<char>(16);
  arena.AllocateAligned(64 * 1024, 8);
  EXPECT_EQ(16 + 64 * 1024, arena.SizeInBytes());
  EXPECT_EQ(first + 16, arena.Allocate<char>(16));
}

TEST_F(TrackedTest, ArenaReusesWhatALargeAllocationGivesBack) {
  constexpr size_t kBound = 100 * 1024;
  constexpr size_t kUsed = 12 * 1024;
  constexpr size_t kCount = 64;
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto* first = arena.Allocate<char>(16);
  std::memset(first, 'f', 16);
  std::vector<std::string_view> kept;
  for (size_t i = 0; i != kCount; ++i) {
    auto* text = arena.Allocate<char>(kBound);
    std::memset(text, static_cast<int>('a' + i % 26), kUsed);
    arena.Shrink(text, kBound, kUsed);
    kept.emplace_back(text, kUsed);
  }
  EXPECT_EQ(16 + kCount * kUsed, arena.SizeInBytes());
  EXPECT_GT(3 * kCount * kUsed, arena.AllocationSize());
  EXPECT_EQ(std::string(16, 'f'), (std::string_view{first, 16}));
  for (size_t i = 0; i != kCount; ++i) {
    EXPECT_EQ(std::string(kUsed, static_cast<char>('a' + i % 26)), kept[i]);
  }
}

TEST_F(TrackedTest, SharedArenaVectorLeavesItsMemoryInTheArena) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  {
    irs::SharedArenaVector<uint64_t> values{arena};
    values.reserve(4);
  }
  EXPECT_EQ(4 * sizeof(uint64_t), arena.SizeInBytes());
  EXPECT_EQ(4, irs::SharedArenaVector<uint64_t>(4, 1, arena).size());
}

TEST_F(TrackedTest, ScopedArenaLeavesItsParent) {
  std::vector<int> log;
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaWithoutKeepReturnsEverythingOnRewind) {
  const auto base = TrackedMemory();
  irs::LocalBudget budget{TestAccount()};
  irs::ArenaAllocator arena{budget, {.first = 256, .keep = 0}};
  arena.AllocateAligned(64, 8);
  EXPECT_EQ(256, arena.AllocationSize());
  EXPECT_LT(base, TrackedMemory());
  arena.Rewind();
  EXPECT_EQ(0, arena.AllocationSize());
  budget.Trim();
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, AnAdoptedArenaLivesUntilItsAdopterDies) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    {
      irs::ArenaAllocator adopter{budget};
      auto* own = adopter.Allocate<uint64_t>(4);
      std::fill_n(own, 4, uint64_t{1});
      uint64_t* adopted = nullptr;
      size_t total = 0;
      {
        irs::ArenaAllocator other{budget};
        adopted = other.Allocate<uint64_t>(4);
        std::fill_n(adopted, 4, uint64_t{2});
        total = adopter.SizeInBytes() + other.SizeInBytes();
        const auto chunks = adopter.AllocationSize() + other.AllocationSize();
        adopter.Adopt(std::move(other));
        EXPECT_EQ(0, other.AllocationSize());
        EXPECT_EQ(chunks, adopter.AllocationSize());
        EXPECT_EQ(total, adopter.SizeInBytes());
      }
      auto* next = adopter.Allocate<uint64_t>(4);
      std::fill_n(next, 4, uint64_t{3});
      EXPECT_EQ(total + 4 * sizeof(uint64_t), adopter.SizeInBytes());
      EXPECT_EQ((std::vector<uint64_t>{1, 1, 1, 1}),
                (std::vector<uint64_t>{own, own + 4}));
      EXPECT_EQ((std::vector<uint64_t>{2, 2, 2, 2}),
                (std::vector<uint64_t>{adopted, adopted + 4}));

      irs::ArenaAllocator moved{std::move(adopter)};
      EXPECT_EQ(0, adopter.AllocationSize());
      EXPECT_EQ(total + 4 * sizeof(uint64_t), moved.SizeInBytes());

      irs::ArenaAllocator empty{budget};
      empty.Adopt(std::move(moved));
      EXPECT_EQ(total + 4 * sizeof(uint64_t), empty.SizeInBytes());
      EXPECT_EQ((std::vector<uint64_t>{3, 3, 3, 3}),
                (std::vector<uint64_t>{next, next + 4}));
    }
    budget.Trim();
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, NestedScopedArenasAreIndependent) {
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ScopedArenasChargeNothingOnceWarm) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaStringsCopyOnlyWhatTheyCannotInline) {
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaMapOverStringsKeepsOneCopyOfAKey) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  irs::ArenaFlatHashMap<duckdb::string_t, uint32_t,
                        irs::containers::StringKeyHash,
                        irs::containers::StringKeyEq>
    ids{arena};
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

TEST_F(TrackedTest, ArenaMemoryIsPoisonedAfterRewind) {
#ifndef ABSL_HAVE_ADDRESS_SANITIZER
  GTEST_SKIP();
#endif
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto* p = reinterpret_cast<volatile char*>(arena.Allocate(64));
  arena.Rewind();
  EXPECT_DEATH(p[0] = 1, "use-after-poison");
}

TEST_F(TrackedTest, ArenaRewindKeepsOnlyItsLargestChunk) {
  irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaRewindFreesAnOversizedChunk) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget{TestAccount()};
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

TEST_F(TrackedTest, ArenaOverTheLimitThrowsAndKeepsItsData) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto* kept = reinterpret_cast<char*>(arena.AllocateAligned(64, 8));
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

TEST_F(TrackedTest, StringChargesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::TrackedString text{irs::TrackedAllocator<>{budget}};
    text.reserve(kMiB);
    EXPECT_LE(base + static_cast<int64_t>(kMiB), TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ByteAllocationsChargeTheBudget) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    auto allocator = irs::TrackedAllocator<>{budget};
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

TEST_F(TrackedTest, ByteAllocationsPastTheLimitThrow) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    auto allocator = irs::TrackedAllocator<>{budget};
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

TEST_F(TrackedTest, AFailedAllocationGivesBackTheReserveItTook) {
  constexpr size_t kHuge = size_t{1} << 47;
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    MemoryLimit limit{2 * kHuge};
    auto allocator = irs::TrackedAllocator<>{budget};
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

TEST_F(TrackedTest, FreeGivesBackTheReserveOnlyPastTwoSteps) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, TrimGivesBackTheSpare) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, MultiTermCollectorChargesItsTerms) {
  constexpr uint32_t kTerms = 1 << 16;
  const auto base = TrackedMemory();
  {
    const irs::BM25 scorer;
    irs::LocalBudget stats_budget{TestAccount()};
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

TEST_F(TrackedTest, MultiTermCollectorOverTheLimitKeepsWhatItCollected) {
  const auto base = TrackedMemory();
  {
    const irs::BM25 scorer;
    irs::LocalBudget stats_budget{TestAccount()};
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

TEST_F(TrackedTest, TrackedHugePageVectorChargesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    [[maybe_unused]] irs::TrackedHugePageVector<uint8_t> values(
      4 * kMiB, irs::TrackedAllocator<>{budget});
    EXPECT_EQ(base + 4 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, AllocationOverTheLimitThrows) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    MemoryLimit limit{16 * kMiB};
    irs::TrackedVector<uint8_t> values{irs::TrackedAllocator<>{budget}};
    EXPECT_THROW(values.reserve(1024 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(0, values.capacity());
    EXPECT_EQ(base, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, BudgetedVectorDrawsFromItsBudget) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, BudgetOverflowChargesThePool) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    budget.Charge(2 * kMiB);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    budget.Free(2 * kMiB);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, BudgetChargesItsSessionOnlyForWhatItHolds) {
  const auto base = TrackedMemory();
  irs::SharedBudget session{irs::gRootBudget,
                            irs::SharedBudget::kUnlimited - 1};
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

TEST_F(TrackedTest, MovedBudgetTakesOverWhatItHolds) {
  const auto base = TrackedMemory();
  irs::SharedBudget session{irs::gRootBudget,
                            irs::SharedBudget::kUnlimited - 1};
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

TEST_F(TrackedTest, SessionRefusesPastItsLimit) {
  const auto base = TrackedMemory();
  {
    irs::SharedBudget session{irs::gRootBudget, kMiB};
    irs::LocalBudget budget{session};
    budget.Charge(kMiB);
    EXPECT_THROW(budget.Charge(1), duckdb::OutOfMemoryException);
    EXPECT_EQ(kMiB, session.Used());
    session.SetLimit(2 * kMiB);
    budget.Charge(kMiB);
    EXPECT_EQ(2 * kMiB, session.Used());
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    budget.Free(2 * kMiB);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, OverdrawPassesTheLimitUntilFreed) {
  const auto base = TrackedMemory();
  {
    irs::SharedBudget session{irs::gRootBudget, kMiB};
    session.Overdraw(2 * kMiB);
    EXPECT_EQ(2 * kMiB, session.Used());
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    EXPECT_THROW(session.Charge(1), duckdb::OutOfMemoryException);
    session.Free(2 * kMiB);
    session.Charge(kMiB);
    EXPECT_EQ(kMiB, session.Used());
    session.Free(kMiB);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ChildChargesTheParentItIsGiven) {
  const auto base = TrackedMemory();
  {
    irs::SharedBudget parent{irs::gRootBudget, kMiB};
    irs::SharedBudget child{parent, irs::SharedBudget::kUnlimited};
    child.Charge(kMiB);
    EXPECT_EQ(kMiB, child.Used());
    EXPECT_EQ(kMiB, parent.Used());
    EXPECT_EQ(base + kMiB, TrackedMemory());
    EXPECT_THROW(child.Charge(1), duckdb::OutOfMemoryException);
    EXPECT_EQ(kMiB, child.Used());
    child.Free(kMiB);
    EXPECT_EQ(0, parent.Used());
  }
  EXPECT_EQ(base, TrackedMemory());
}

struct CacheReclaimer final : irs::MemoryReclaimer {
  explicit CacheReclaimer(irs::SharedBudget& account) : account{account} {}

  bool ReclaimMemory(size_t bytes) final {
    ++reclaims;
    missing = bytes;
    if (cached == 0) {
      return false;
    }
    account.Free(std::exchange(cached, 0));
    return true;
  }

  irs::SharedBudget& account;
  size_t cached = 0;
  size_t missing = 0;
  size_t reclaims = 0;
};

TEST_F(TrackedTest, BudgetReclaimsBeforeRefusing) {
  const auto base = TrackedMemory();
  {
    irs::SharedBudget account{irs::gRootBudget, 2 * kMiB};
    CacheReclaimer cache{account};
    ASSERT_TRUE(account.ReplaceReclaimer(nullptr, &cache));
    EXPECT_FALSE(account.ReplaceReclaimer(nullptr, &cache));
    account.Charge(2 * kMiB);
    cache.cached = 2 * kMiB;
    EXPECT_EQ(kMiB, account.TryCharge(kMiB));
    EXPECT_EQ(0, cache.reclaims);
    irs::SharedBudget child{account, irs::SharedBudget::kUnlimited};
    child.Charge(kMiB);
    EXPECT_EQ(1, cache.reclaims);
    EXPECT_EQ(kMiB, cache.missing);
    EXPECT_EQ(kMiB, child.Used());
    EXPECT_EQ(kMiB, account.Used());
    EXPECT_THROW(child.Charge(2 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(2, cache.reclaims);
    EXPECT_THROW(child.Charge(3 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(2, cache.reclaims);
    EXPECT_EQ(kMiB, child.Used());
    EXPECT_EQ(kMiB, account.Used());
    EXPECT_EQ(0, child.TryCharge(kMiB));
    child.Free(2 * kMiB);
    EXPECT_TRUE(account.ReplaceReclaimer(&cache, nullptr));
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, BudgetCountsItsCachedChargesExactly) {
  constexpr size_t kCharge = 1024;
  constexpr size_t kCharges = 100;
  const auto base = TrackedMemory();
  {
    irs::SharedBudget cache{irs::gRootBudget, irs::SharedBudget::kUnlimited};
    for (size_t i = 0; i != kCharges; ++i) {
      cache.Charge(kCharge);
    }
    EXPECT_EQ(kCharges * kCharge, cache.Used());
    EXPECT_EQ(base + kCharges * kCharge, TrackedMemory());
    for (size_t i = 0; i != kCharges; ++i) {
      cache.Free(kCharge);
    }
    EXPECT_EQ(0, cache.Used());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, BudgetKeepsItsLimitExactOverCachedCharges) {
  constexpr size_t kKiB = 1024;
  irs::SharedBudget cache{irs::gRootBudget, irs::SharedBudget::kUnlimited};
  for (size_t i = 0; i != 10; ++i) {
    cache.Charge(kKiB);
  }
  cache.SetLimit(16 * kKiB);
  EXPECT_THROW(cache.Charge(7 * kKiB), duckdb::OutOfMemoryException);
  for (size_t i = 0; i != 6; ++i) {
    cache.Charge(kKiB);
  }
  EXPECT_THROW(cache.Charge(1), duckdb::OutOfMemoryException);
  EXPECT_EQ(16 * kKiB, cache.Used());
  cache.Free(16 * kKiB);
  EXPECT_EQ(0, cache.Used());
}

TEST_F(TrackedTest, ConcurrentLargeChargesStayWithinTheLimit) {
  constexpr size_t kThreads = 4;
  constexpr size_t kRounds = 2000;
  constexpr size_t kCharge = 5 * kMiB;
  constexpr size_t kLimit = 8 * kMiB;
  const auto base = TrackedMemory();
  {
    irs::SharedBudget shared{irs::gRootBudget, kLimit};
    size_t most = 0;
    std::barrier sync{static_cast<ptrdiff_t>(kThreads),
                      [&]() noexcept { most = std::max(most, shared.Used()); }};
    {
      std::vector<std::jthread> threads;
      for (size_t i = 0; i != kThreads; ++i) {
        threads.emplace_back([&] {
          for (size_t round = 0; round != kRounds; ++round) {
            sync.arrive_and_wait();
            bool charged = true;
            try {
              shared.Charge(kCharge);
            } catch (const duckdb::OutOfMemoryException&) {
              charged = false;
            }
            sync.arrive_and_wait();
            if (charged) {
              shared.Free(kCharge);
            }
          }
        });
      }
    }
    EXPECT_EQ(kCharge, most);
    EXPECT_EQ(0, shared.Used());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ChargesOnTheRootEvictTheEnginesBlocks) {
  constexpr size_t kBlocks = 16;
  auto& buffers = duckdb::BufferManager::GetBufferManager(
    irs::DuckDBEngine::Instance().instance());
  auto& pool = buffers.GetBufferPool();
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  for (size_t i = 0; i != kBlocks; ++i) {
    blocks.push_back(
      buffers.Allocate(duckdb::MemoryTag::EXTENSION, kMiB).GetBlockHandle());
  }
  const auto evicted = [&] {
    return absl::c_count_if(blocks, [](const auto& block) {
      return block->GetMemory().IsUnloaded();
    });
  };
  ASSERT_EQ(0, evicted());
  const auto pooled = pool.GetUsedMemory();
  {
    MemoryLimit limit{4 * kMiB};
    EXPECT_EQ(irs::gRootBudget.Limit(), pool.GetMaxMemory());
    auto* data = TestAccount().AllocateData(8 * kMiB);
    EXPECT_LE(irs::gRootBudget.Used(), irs::gRootBudget.Limit());
    EXPECT_LT(0, evicted());
    EXPECT_LE(pool.GetUsedMemory() + 4 * kMiB, pooled);
    EXPECT_THROW(TestAccount().AllocateData(irs::gRootBudget.Limit()),
                 duckdb::OutOfMemoryException);
    TestAccount().FreeData(data, 8 * kMiB);
  }
}

duckdb::hash_t HashThroughVectors(const duckdb::Value& value) {
  const duckdb::Vector input{value, duckdb::count_t{1}};
  duckdb::Vector result{duckdb::LogicalType::HASH, 1};
  duckdb::VectorOperations::Hash(input, result);
  result.Flatten();
  return duckdb::FlatVector::GetData<duckdb::hash_t>(result)[0];
}

TEST_F(TrackedTest, ValueHashIsTheVectorHashAndTakesNoMemory) {
  using duckdb::LogicalType;
  using duckdb::Value;
  const auto null_int = Value{LogicalType::INTEGER};
  const auto null_text = Value{LogicalType::VARCHAR};
  const auto pair = [](Value a, Value b) {
    return Value::STRUCT({{"a", std::move(a)}, {"b", std::move(b)}});
  };
  const auto ints = Value::LIST(
    LogicalType::INTEGER, {Value::INTEGER(1), null_int, Value::INTEGER(-7)});
  const auto no_ints = Value::LIST(LogicalType::INTEGER, {});
  const auto null_ints = Value{ints.type()};
  const auto array = Value::ARRAY(
    LogicalType::DOUBLE, {Value::DOUBLE(-0.0), Value{LogicalType::DOUBLE}});
  const auto nested =
    pair(ints, pair(null_text, Value{"a text too long to inline"}));
  std::vector<Value> values{
    Value::BOOLEAN(true),
    Value::TINYINT(-3),
    Value::SMALLINT(300),
    Value::INTEGER(42),
    Value::BIGINT(int64_t{1} << 40),
    Value::UTINYINT(200),
    Value::USMALLINT(60000),
    Value::UINTEGER(4000000000),
    Value::UBIGINT(uint64_t{1} << 63),
    Value::HUGEINT(duckdb::hugeint_t{7, 9}),
    Value::UHUGEINT(duckdb::uhugeint_t{7, 9}),
    Value::FLOAT(1.5F),
    Value::DOUBLE(-0.0),
    Value::DATE(duckdb::date_t{20803}),
    Value::INTERVAL(1, 31, 5),
    Value::DECIMAL(int64_t{12345}, 10, 2),
    Value{""},
    Value{"short"},
    Value{"a text too long to inline"},
    Value::BLOB(duckdb::const_data_ptr_cast("\0\1\2"), 3),
    ints,
    no_ints,
    Value::LIST(ints.type(), {ints, null_ints, no_ints}),
    array,
    Value::LIST(array.type(), {array, Value{array.type()}}),
    pair(null_int, null_text),
    pair(Value::INTEGER(1), null_ints),
    pair(null_ints, Value::INTEGER(1)),
    pair(no_ints, Value{array.type()}),
    nested,
    pair(Value{nested.type()}, Value::INTEGER(1)),
    Value::LIST(nested.type(), {nested, Value{nested.type()}}),
    Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER,
               {Value{"k"}, Value{"l"}}, {Value::INTEGER(1), null_int}),
    Value::UNION({{"i", LogicalType::INTEGER}, {"t", LogicalType::VARCHAR}}, 1,
                 Value{"t"}),
  };
  std::vector<duckdb::hash_t> expected;
  for (const auto& value : values) {
    expected.push_back(HashThroughVectors(value));
  }
  {
    MemoryLimit limit{0};
    for (size_t i = 0; i != values.size(); ++i) {
      EXPECT_EQ(expected[i], values[i].Hash()) << values[i].type().ToString();
    }
    EXPECT_EQ(0, null_int.Hash());
  }
  duckdb::value_set_t set;
  for (int i = 0; i != 256; ++i) {
    set.insert(pair(Value::INTEGER(i), ints));
  }
  EXPECT_EQ(256, set.size());
  EXPECT_TRUE(set.contains(pair(Value::INTEGER(42), ints)));
}

TEST_F(TrackedTest, LargeArenaAllocationChargesOnlyItsSize) {
  constexpr int64_t kHeader = 32;
  constexpr int64_t kFirst = 4 * kMiB + 1 + kHeader;
  const auto base = TrackedMemory();
  {
    irs::ArenaAllocator arena{TestAccount()};
    std::memset(arena.Allocate(4 * kMiB + 1), 1, 4 * kMiB + 1);
    EXPECT_EQ(base + kFirst, TrackedMemory());
    std::memset(arena.AllocateAligned(64), 2, 64);
    EXPECT_EQ(base + 3 * kFirst, TrackedMemory());
    arena.Allocate(32 * kMiB);
    EXPECT_EQ(base + 3 * kFirst + 32 * kMiB + kHeader, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, CachedFramesCountOnceAndGiveWayToAllocations) {
  constexpr size_t kFrames = 8;
  auto& db = irs::DuckDBEngine::Instance().instance();
  auto& cache = db.GetObjectCache();
  auto& pool = duckdb::BufferManager::GetBufferManager(db).GetBufferPool();
  const auto key = [](size_t i) { return absl::StrCat("tracked_test_", i); };
  absl::Cleanup clear = [&] {
    for (size_t i = 0; i != kFrames; ++i) {
      cache.Delete(key(i));
    }
  };
  const auto cached = [&] {
    size_t count = 0;
    for (size_t i = 0; i != kFrames; ++i) {
      count += cache.Get<irs::codecs::DecodedFrame>(key(i)) != nullptr;
    }
    return count;
  };
  const auto base = pool.GetMemory().Used();
  const auto weight = cache.GetCurrentMemory();
  for (size_t i = 0; i != kFrames; ++i) {
    cache.Put(key(i), std::make_shared<irs::codecs::DecodedFrame>(kMiB));
  }
  ASSERT_EQ(kFrames, cached());
  EXPECT_EQ(base + kFrames * kMiB, pool.GetMemory().Used());
  EXPECT_EQ(weight + kFrames * kMiB, cache.GetCurrentMemory());
  {
    MemoryLimit limit{2 * kMiB};
    auto* data = TestAccount().AllocateData(4 * kMiB);
    EXPECT_LE(pool.GetMemory().Used(), pool.GetMaxMemory());
    EXPECT_LT(0, cached());
    EXPECT_GT(kFrames, cached());
    TestAccount().FreeData(data, 4 * kMiB);
  }
}

TEST_F(TrackedTest, BudgetEstimateNeverWrapsBelowZero) {
  constexpr size_t kKiB = 1024;
  constexpr size_t kCharges = 40;
  const auto base = TrackedMemory();
  {
    irs::SharedBudget cache{irs::gRootBudget, irs::SharedBudget::kUnlimited};
    for (size_t i = 0; i != kCharges; ++i) {
      cache.Charge(kKiB);
    }
    cache.Free(kCharges * kKiB);
    EXPECT_EQ(0, cache.Used());
    EXPECT_EQ(0, cache.Estimate());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, BytesPastTheMaximumAllocationThrow) {
  constexpr size_t kTooLarge = size_t{1} << 48;
  const auto alloc = TestAlloc();
  EXPECT_THROW(alloc.AllocateData(kTooLarge), duckdb::InternalException);
  auto* data = alloc.AllocateData(64);
  EXPECT_THROW(alloc.ReallocateData(data, 64, kTooLarge),
               duckdb::InternalException);
  alloc.FreeData(data, 64);
}

TEST_F(TrackedTest, BufferAllocatorReallocationChargesTheDifference) {
  auto db = tests::NewInstance();
  auto& pool =
    duckdb::BufferManager::GetBufferManager(*db.instance).GetBufferPool();
  auto allocator = duckdb::BufferAllocator::Get(*db.instance);
  const auto& tag = pool.GetAccount(duckdb::MemoryTag::ALLOCATOR);
  const auto tagged = tag.Used();
  auto* data = allocator.AllocateData(kMiB);
  EXPECT_EQ(data, allocator.ReallocateData(data, kMiB, kMiB));
  data = allocator.ReallocateData(data, kMiB, 2 * kMiB);
  EXPECT_EQ(tagged + 2 * kMiB, tag.Used());
  data = allocator.ReallocateData(data, 2 * kMiB, kMiB / 2);
  EXPECT_EQ(tagged + kMiB / 2, tag.Used());
  allocator.FreeData(data, kMiB / 2);
  EXPECT_EQ(tagged, tag.Used());
}

TEST_F(TrackedTest, BufferAllocatorChargesItsPool) {
  auto db = tests::NewInstance();
  auto& pool =
    duckdb::BufferManager::GetBufferManager(*db.instance).GetBufferPool();
  auto allocator = duckdb::BufferAllocator::Get(*db.instance);
  const auto& tag = pool.GetAccount(duckdb::MemoryTag::ALLOCATOR);
  const auto tagged = tag.Used();
  const auto pooled = pool.GetUsedMemory();
  auto* data = allocator.AllocateData(kMiB);
  EXPECT_EQ(tagged + kMiB, tag.Used());
  EXPECT_EQ(pooled + kMiB, pool.GetUsedMemory());
  allocator.FreeData(data, kMiB);
  EXPECT_EQ(tagged, tag.Used());
  EXPECT_EQ(pooled, pool.GetUsedMemory());
}

TEST_F(TrackedTest, BufferAllocatorPastThePoolLimitThrows) {
  auto db = tests::NewInstance();
  auto& pool =
    duckdb::BufferManager::GetBufferManager(*db.instance).GetBufferPool();
  auto allocator = duckdb::BufferAllocator::Get(*db.instance);
  const auto& tag = pool.GetAccount(duckdb::MemoryTag::ALLOCATOR);
  const auto limit = pool.GetMaxMemory();
  const auto used = pool.GetMemory().Used();
  pool.SetLimit(used + kMiB, "");
  absl::Cleanup restore = [&] { pool.SetLimit(limit, ""); };
  const auto tagged = tag.Used();
  EXPECT_THROW(allocator.AllocateData(used + 2 * kMiB),
               duckdb::OutOfMemoryException);
  EXPECT_EQ(tagged, tag.Used());
  auto* data = allocator.AllocateData(kMiB);
  EXPECT_EQ(tagged + kMiB, tag.Used());
  allocator.FreeData(data, kMiB);
}

TEST_F(TrackedTest, TrackedUniquePtrGivesItsBytesBackToItsBudget) {
  struct Base {
    virtual ~Base() = default;
  };
  struct Derived final : Base {
    std::array<char, 1000> bytes{};
  };
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    const irs::TrackedAllocator<> alloc{budget};
    irs::TrackedUniquePtr<Base> object = irs::MakeTrackedUnique<Derived>(alloc);
    EXPECT_EQ(base + sizeof(Derived), TrackedMemory());
    auto other = irs::MakeTrackedUnique<Derived>(alloc);
    EXPECT_EQ(base + 2 * sizeof(Derived), TrackedMemory());
    object = std::move(other);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, BudgetGrowsItsReserveByWhatItHoldsUpToAStep) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, BudgetTakesOnlyItsShortfallAtTheLimit) {
  irs::SharedBudget session{irs::gRootBudget, 2 * kMiB};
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

TEST_F(TrackedTest, HashSetSurvivesAFailedGrowth) {
  irs::LocalBudget budget{TestAccount()};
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

template<typename Map>
void CheckMap(const Map& map, uint64_t size) {
  ASSERT_EQ(size, map.size());
  EXPECT_FALSE(map.contains(size));
  for (uint64_t key = 0; key < size; ++key) {
    const auto it = map.find(key);
    ASSERT_NE(map.end(), it);
    EXPECT_EQ(key, it->second.back());
  }
}

template<template<typename...> typename HashMap>
void FailMapAllocations() {
  using Value = irs::TrackedVector<uint64_t>;
  using Map = HashMap<uint64_t, Value, absl::Hash<uint64_t>, std::equal_to<>,
                      irs::TrackedAllocator<std::pair<const uint64_t, Value>>>;
  size_t refused = 0;
  size_t refused_copies = 0;
  for (size_t bytes = 0; bytes < 32 * 1024; bytes += 64) {
    irs::SharedBudget budget{irs::gRootBudget, bytes};
    const irs::TrackedAllocator<> alloc{budget};
    {
      Map map{typename Map::allocator_type{alloc}};
      uint64_t next = 0;
      try {
        for (; next < 200; ++next) {
          if (next % 3 == 0) {
            map.try_emplace(next, 8, next, alloc);
          } else if (next % 3 == 1) {
            map.lazy_emplace(next, [&](const auto& construct) {
              construct(next, Value(8, next, alloc));
            });
          } else {
            map.insert(typename Map::value_type{next, Value(8, next, alloc)});
          }
        }
      } catch (const duckdb::OutOfMemoryException&) {
        ++refused;
      }
      CheckMap(map, next);
      for (uint64_t size = next; size != 0; size /= 2) {
        while (map.size() != size) {
          map.erase(map.size() - 1);
        }
        try {
          const Map copy{map};
          CheckMap(copy, size);
        } catch (const duckdb::OutOfMemoryException&) {
          ++refused_copies;
        }
        CheckMap(map, size);
      }
    }
    EXPECT_EQ(0, budget.Used());
  }
  EXPECT_LT(100, refused);
  EXPECT_LT(100, refused_copies);
}

TEST_F(TrackedTest, NodeHashMapLosesOnlyTheElementItCouldNotAllocate) {
  FailMapAllocations<absl::node_hash_map>();
}

TEST_F(TrackedTest, FlatHashMapLosesOnlyTheElementItCouldNotAllocate) {
  FailMapAllocations<absl::flat_hash_map>();
}

TEST_F(TrackedTest, BudgetedAllocationPassesAtTheLimit) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::LocalBudget empty{TestAccount()};
    {
      irs::TrackedVector<uint8_t> warm{irs::TrackedAllocator<>{budget}};
      warm.reserve(2 * kMiB);
    }
    MemoryLimit limit{0};
    EXPECT_THROW(empty.Charge(kMiB), duckdb::OutOfMemoryException);
    EXPECT_THROW(budget.Charge(16 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    [[maybe_unused]] irs::TrackedVector<uint64_t> array(
      kMiB / 8, irs::TrackedAllocator<uint64_t>{budget});
    auto allocator = irs::TrackedAllocator<>{budget};
    auto* data = allocator.AllocateData(kMiB / 2);
    allocator.FreeData(data, kMiB / 2);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, MallocChargesItsBudget) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    void* const account = irs::BudgetRef{budget}.Opaque();
    auto* p = irs::TrackedMallocHook(account, kMiB);
    ASSERT_NE(nullptr, p);
    EXPECT_LE(base + static_cast<int64_t>(kMiB), TrackedMemory());
    irs::TrackedFreeHook(account, p);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, MallocOverTheLimitReturnsNull) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    MemoryLimit limit{16 * kMiB};
    EXPECT_EQ(nullptr, irs::TrackedMallocHook(irs::BudgetRef{budget}.Opaque(),
                                              1024 * kMiB));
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

TEST_F(TrackedTest, Lz4HighCompressionStateIsCharged) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::codecs::Lz4::Compressor compressor{irs::TrackedAllocator<>{budget},
                                            LZ4HC_CLEVEL_DEFAULT};
    EXPECT_LE(base + static_cast<int64_t>(sizeof(LZ4_streamHC_t)),
              TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ZstdContextChargesItsWorkspace) {
  const auto raw = absl::StrJoin(Texts(1024, 64), "");
  std::string out(irs::codecs::Zstd::Bound(raw.size()), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::codecs::Zstd::Compressor compressor{irs::TrackedAllocator<>{budget},
                                             3};
    compressor.Compress(raw.data(), raw.size(), out.data(), out.size());
    EXPECT_LT(base, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, ZstdOverTheLimitThrowsOutOfMemory) {
  const auto raw = absl::StrJoin(Texts(16 * 1024, 64), "");
  std::string out(irs::codecs::Zstd::Bound(raw.size()), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::codecs::Zstd::Compressor compressor{irs::TrackedAllocator<>{budget},
                                             19};
    MemoryLimit limit{kMiB / 4};
    EXPECT_THROW(
      compressor.Compress(raw.data(), raw.size(), out.data(), out.size()),
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, KMeansOverTheLimitThrows) {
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
    irs::LocalBudget budget{TestAccount()};
    const irs::TrackedAllocator<> alloc{budget};
    {
      irs::TrackedVector<float> centroids(kClusters * kDim, alloc);
      EXPECT_EQ(kClusters * kDim,
                irs::TrainCentroidsInto(alloc, irs::VectorMetric::L2Sqr,
                                        data.data(), kRows, kClusters, kDim, 1,
                                        2, 1, algo, nullptr, centroids) *
                  kDim);
    }
    MemoryLimit limit{kMiB / 4};
    EXPECT_THROW(
      {
        irs::TrackedVector<float> centroids(kClusters * kDim, alloc);
        irs::TrainCentroidsInto(alloc, irs::VectorMetric::L2Sqr, data.data(),
                                kRows, kClusters, kDim, 1, 2, 1, algo, nullptr,
                                centroids);
      },
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, CentroidAssignmentOverTheLimitThrows) {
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
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, PcaTrainingOverTheLimitThrows) {
  constexpr uint32_t kDim = 256;
  constexpr size_t kRows = 2048;
  std::mt19937_64 rng{5};
  std::uniform_real_distribution<float> value{-1.f, 1.f};
  std::vector<float> data(kRows * kDim);
  for (auto& v : data) {
    v = value(rng);
  }
  const auto train = [&] {
    irs::LocalBudget budget{TestAccount()};
    const irs::TrackedAllocator<> alloc{budget};
    irs::TrackedVector<float> rotation{alloc};
    irs::TrainPcaRotation(alloc, data.data(), kRows, kDim, rotation);
    return rotation.size();
  };
  const auto base = TrackedMemory();
  EXPECT_EQ(size_t{kDim} * kDim, train());
  {
    MemoryLimit limit{kMiB / 4};
    EXPECT_THROW(train(), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TopKTreeIsCharged) {
  std::vector<irs::ScoreDoc> hits(size_t{1} << 20);
  std::atomic<irs::score_t> threshold{
    std::numeric_limits<irs::score_t>::lowest()};
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    const irs::LoserScoreCollector collector{threshold, hits,
                                             irs::TrackedAllocator<>{budget}};
    EXPECT_GE(TrackedMemory() - base,
              static_cast<int64_t>(hits.size() * sizeof(uint64_t)));
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, AnnFloorOverTheLimitThrows) {
  constexpr uint32_t kSlots = uint32_t{1} << 20;
  constexpr auto kSeed = std::numeric_limits<irs::score_t>::lowest();
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    const irs::ann::SharedFloor floor{kSlots, kSeed,
                                      irs::TrackedAllocator<>{budget}};
    EXPECT_GE(TrackedMemory() - base,
              static_cast<int64_t>(2 * size_t{kSlots} * sizeof(irs::score_t)));
  }
  EXPECT_EQ(base, TrackedMemory());
  {
    MemoryLimit limit{kMiB};
    irs::LocalBudget budget{TestAccount()};
    EXPECT_THROW(
      (irs::ann::SharedFloor{kSlots, kSeed, irs::TrackedAllocator<>{budget}}),
      duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, PhraseExpansionOverTheLimitThrows) {
  constexpr size_t kTerms = 64 * 1024;
  irs::ByPhraseOptions phrase{TestAccount()};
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
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    const auto expanded = expand(arena);
    const auto before = TrackedMemory();
    const irs::CompiledPhrase compiled{arena, phrase, expanded, {}};
    EXPECT_EQ(kTerms + 1, compiled.accept.Size());
    EXPECT_GT(TrackedMemory(), before);
  }
  EXPECT_EQ(base, TrackedMemory());
  {
    irs::LocalBudget terms_budget{TestAccount()};
    irs::ArenaAllocator terms{terms_budget};
    const auto expanded = expand(terms);
    MemoryLimit limit{kMiB / 4};
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    EXPECT_THROW((irs::CompiledPhrase{arena, phrase, expanded, {}}),
                 duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, DictionaryTrainingOverTheLimitThrows) {
  const auto texts = Texts(16 * 1024, 64);
  const auto frames = absl::StrJoin(texts, "");
  std::vector<size_t> sizes;
  sizes.reserve(texts.size());
  for (const auto& text : texts) {
    sizes.push_back(text.size());
  }
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::codecs::Lz4::Compressor compressor{irs::TrackedAllocator<>{budget}, 0};
    EXPECT_TRUE(compressor.Train(frames, sizes));
  }
  {
    irs::LocalBudget budget{TestAccount()};
    irs::codecs::Lz4::Compressor compressor{irs::TrackedAllocator<>{budget}, 0};
    MemoryLimit limit{kMiB / 8};
    EXPECT_THROW(compressor.Train(frames, sizes), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TextColumnCompressionOverTheLimitThrows) {
  auto& db = irs::DuckDBEngine::Instance().instance();
  tests::IndexDir dir{db, TestEnv::MemoryRoot()};
  const auto texts = Texts(64 * 1024, 64);
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, FlatRowsKeepTheirRowsInOneChargedArray) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, TrackedBufferGrowsThroughItsOwnersAllocator) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, TrackedBufferOverwriteReusesItsCapacity) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, StableVectorKeepsAddressesAndGrowsInSmallChunks) {
  struct Big {
    Big(int value, int& alive) noexcept : value{value}, alive{&alive} {
      ++alive;
    }
    ~Big() { --*alive; }

    std::array<char, 1000> bytes{};
    int value;
    int* alive;
  };
  const auto base = TrackedMemory();
  int alive = 0;
  {
    irs::containers::StableVector<Big> values{TestAccount()};
    EXPECT_EQ(base, TrackedMemory());

    values.emplace_back(0, alive);
    EXPECT_LE(base + static_cast<int64_t>(sizeof(Big)), TrackedMemory());
    EXPECT_GT(base + static_cast<int64_t>(2 * sizeof(Big)), TrackedMemory());

    std::vector<const Big*> addresses{&values[0]};
    for (int i = 1; i != 40; ++i) {
      addresses.push_back(&values.emplace_back(i, alive));
    }
    EXPECT_EQ(40, alive);
    EXPECT_GT(base + static_cast<int64_t>((40 + 16) * sizeof(Big)),
              TrackedMemory());
    for (int i = 0; i != 40; ++i) {
      EXPECT_EQ(addresses[i], &values[i]);
      EXPECT_EQ(i, values[i].value);
    }
    int expected = 0;
    for (const auto& value : std::as_const(values)) {
      EXPECT_EQ(expected++, value.value);
    }
    EXPECT_EQ(40, expected);
    EXPECT_EQ(39, values.back().value);

    values.clear();
    EXPECT_EQ(0, alive);
    EXPECT_EQ(base, TrackedMemory());

    values.reserve(5);
    const auto reserved = TrackedMemory();
    for (int i = 0; i != 5; ++i) {
      values.emplace_back(i, alive);
    }
    EXPECT_EQ(reserved, TrackedMemory());
    EXPECT_EQ(&values[0] + 4, &values[4]);
    values.emplace_back(5, alive);
    EXPECT_EQ(6U, values.size());
  }
  EXPECT_EQ(0, alive);
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TrackedOwnedPtrFreesThroughItsElementsAllocator) {
  struct Owner {
    explicit Owner(irs::TrackedAllocator<> alloc) : values(1024, alloc) {}

    irs::TrackedAllocator<> get_allocator() const noexcept {
      return values.get_allocator();
    }

    irs::TrackedVector<uint64_t> values;
  };
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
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

TEST_F(TrackedTest, TrackedStringsChargeOnlyStringsLongerThanInline) {
  constexpr std::array<std::string_view, 3> kWords{
    "", "short", "a string longer than any inline one"};
  int64_t long_bytes = 0;
  for (const auto word : kWords) {
    if (word.size() > duckdb::string_t::INLINE_LENGTH) {
      long_bytes += static_cast<int64_t>(word.size());
    }
  }
  const auto base = TrackedMemory();
  {
    irs::containers::TrackedStrings strings{TestAccount()};
    strings.reserve(kWords.size());
    const auto reserved = TrackedMemory();
    for (const auto word : kWords) {
      strings.push_back(word);
    }
    EXPECT_LE(reserved + long_bytes, TrackedMemory());
    if (long_bytes == 0) {
      EXPECT_EQ(reserved, TrackedMemory());
    }
    for (size_t i = 0; i != kWords.size(); ++i) {
      EXPECT_EQ(kWords[i], strings[i].AsView());
    }

    const auto copy = strings;
    EXPECT_EQ(strings, copy);
    EXPECT_NE(strings[2].GetData(), copy[2].GetData());
    EXPECT_EQ(absl::HashOf(strings), absl::HashOf(copy));

    strings.erase(2);
    ASSERT_EQ(2U, strings.size());
    EXPECT_EQ("short", strings[1].AsView());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TrackedStringsSortUniqueFreesTheDuplicatesItDrops) {
  const auto base = TrackedMemory();
  {
    irs::containers::TrackedStrings strings{TestAccount()};
    for (const std::string_view word :
         {"zeta and a few more letters", "alpha", "zeta and a few more letters",
          "alpha", "mid"}) {
      strings.push_back(word);
    }
    strings.SortUnique();
    ASSERT_EQ(3U, strings.size());
    EXPECT_EQ("alpha", strings[0].AsView());
    EXPECT_EQ("mid", strings[1].AsView());
    EXPECT_EQ("zeta and a few more letters", strings[2].AsView());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, OwnedStringIsBuiltInPlaceAndHandedOverWithoutACopy) {
  const auto base = TrackedMemory();
  {
    const irs::TrackedAllocator<> alloc = TestAccount();
    irs::containers::TrackedStrings strings{alloc};
    strings.reserve(2);

    irs::containers::OwnedString shortish{alloc};
    shortish.Append("ab");
    shortish.push_back('c');
    EXPECT_EQ("abc", shortish.View());

    irs::containers::OwnedString built{alloc};
    std::string expected;
    for (char c = 'a'; c != 'z'; ++c) {
      built.push_back(c);
      expected.push_back(c);
      EXPECT_EQ(expected, built.View());
    }
    built.Append(expected);
    expected += expected;
    EXPECT_EQ(expected, built.View());

    const auto* bytes = built.View().data();
    strings.push_back(std::move(built));
    strings.push_back(std::move(shortish));
    ASSERT_EQ(2U, strings.size());
    EXPECT_EQ(expected, strings[0].AsView());
    EXPECT_EQ(bytes, strings[0].GetData());
    EXPECT_EQ("abc", strings[1].AsView());
    EXPECT_EQ(
      duckdb::string_t(expected.data(), static_cast<uint32_t>(expected.size())),
      strings[0]);

    auto taken = strings.Take(0);
    EXPECT_EQ(bytes, taken.View().data());
    EXPECT_EQ(expected, taken.View());
    ASSERT_EQ(2U, strings.size());
    EXPECT_TRUE(strings[0].AsView().empty());
    EXPECT_EQ("abc", strings[1].AsView());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TrackedStringsMoveTheirBytesBetweenThemselves) {
  constexpr std::string_view kLong = "a string longer than any inline one";
  const auto base = TrackedMemory();
  {
    const irs::TrackedAllocator<> alloc = TestAccount();
    irs::containers::TrackedStrings first{alloc};
    first.push_back("one");
    irs::containers::TrackedStrings second{alloc};
    second.push_back(kLong);
    second.push_back("two");
    const auto* bytes = second[0].GetData();

    first.Append(std::move(second));
    EXPECT_TRUE(second.empty());
    ASSERT_EQ(3U, first.size());
    EXPECT_EQ("one", first[0].AsView());
    EXPECT_EQ(kLong, first[1].AsView());
    EXPECT_EQ(bytes, first[1].GetData());
    EXPECT_EQ("two", first[2].AsView());

    for (size_t i = 0; i != first.size(); ++i) {
      first.AppendTo(i, kLong);
    }
    EXPECT_EQ(absl::StrCat("one", kLong), first[0].AsView());
    EXPECT_EQ(absl::StrCat(kLong, kLong), first[1].AsView());
    EXPECT_EQ(absl::StrCat("two", kLong), first[2].AsView());

    std::vector<std::string> taken;
    for (size_t i = 0; i != first.size(); ++i) {
      const auto* data = first[i].GetData();
      const auto value = first.Take(i);
      EXPECT_EQ(data, value.View().data());
      EXPECT_TRUE(first[i].AsView().empty());
      taken.emplace_back(value.View());
    }
    EXPECT_EQ((std::vector<std::string>{absl::StrCat("one", kLong),
                                        absl::StrCat(kLong, kLong),
                                        absl::StrCat("two", kLong)}),
              taken);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TrackedStringsEraseIfFreesWhatItErases) {
  const auto base = TrackedMemory();
  {
    irs::containers::TrackedStrings strings{TestAccount()};
    for (const std::string_view word :
         {"drop a string longer than inline", "keep", "drop",
          "keep a string longer than inline"}) {
      strings.push_back(word);
    }
    strings.EraseIf([](const duckdb::string_t& value) {
      return value.AsView().starts_with("drop");
    });
    ASSERT_EQ(2U, strings.size());
    EXPECT_EQ("keep", strings[0].AsView());
    EXPECT_EQ("keep a string longer than inline", strings[1].AsView());

    strings.Truncate(1);
    ASSERT_EQ(1U, strings.size());
    EXPECT_EQ("keep", strings[0].AsView());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TrackedBufferReservesExactly) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    const irs::TrackedAllocator<> alloc{budget};
    irs::containers::TrackedBuffer<uint64_t> row;
    row.emplace_back(alloc, uint64_t{7});
    row.Reserve(alloc, 3);
    EXPECT_EQ(4U, row.capacity());
    row.Reserve(alloc, 9);
    EXPECT_EQ(9U, row.capacity());
    ASSERT_EQ(1U, row.size());
    EXPECT_EQ(7U, row[0]);
    EXPECT_LE(base + static_cast<int64_t>(9 * sizeof(uint64_t)),
              TrackedMemory());
    row.Free(alloc);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST_F(TrackedTest, TrackedUniquePtrFreesTheMostDerivedObjectThroughAnyBase) {
  struct First {
    virtual ~First() = default;
    uint64_t first = 0;
  };
  struct Second {
    virtual ~Second() = default;
    uint64_t second = 0;
  };
  struct Both final : First, Second {
    std::array<uint64_t, 16> values{};
  };
  irs::SharedBudget account{irs::gRootBudget, irs::SharedBudget::kUnlimited};
  {
    irs::TrackedUniquePtr<Second> second =
      irs::MakeTrackedUnique<Both>(irs::TrackedAllocator<>{account});
    EXPECT_NE(static_cast<void*>(second.get()),
              static_cast<void*>(static_cast<Both*>(second.get())));
    EXPECT_EQ(sizeof(Both), account.Used());
  }
  EXPECT_EQ(0U, account.Used());
}

TEST_F(TrackedTest, TrackedObjectsChargeTheAccountTheyAreCreatedOn) {
  struct Base : irs::Tracked {
    virtual ~Base() = default;
  };
  struct Derived final : Base {
    std::array<uint64_t, 64> values{};
  };
  struct alignas(128) Aligned final : Base {
    uint64_t value = 0;
  };
  irs::SharedBudget account{irs::gRootBudget, irs::SharedBudget::kUnlimited};
  const irs::TrackedAllocator<> alloc{account};
  const auto root = TrackedMemory();
  {
    std::unique_ptr<Base> derived{new (alloc) Derived};
    const auto charged = account.Used();
    EXPECT_LE(sizeof(Derived), charged);
    std::unique_ptr<Base> aligned{new (alloc) Aligned};
    EXPECT_EQ(0U,
              reinterpret_cast<uintptr_t>(aligned.get()) % alignof(Aligned));
    EXPECT_LE(charged + sizeof(Aligned), account.Used());
    derived.reset();
    EXPECT_GT(charged, account.Used());
    EXPECT_EQ(root + static_cast<int64_t>(account.Used()), TrackedMemory());
  }
  EXPECT_EQ(0U, account.Used());
  EXPECT_EQ(root, TrackedMemory());
}

TEST_F(TrackedTest, TrackedObjectsGiveTheirBytesBackWhenConstructionThrows) {
  struct Throwing : irs::Tracked {
    Throwing() { throw std::runtime_error{"constructor"}; }
    std::array<uint64_t, 64> values{};
  };
  irs::SharedBudget account{irs::gRootBudget, irs::SharedBudget::kUnlimited};
  const irs::TrackedAllocator<> alloc{account};
  EXPECT_THROW(std::ignore = new (alloc) Throwing, std::runtime_error);
  EXPECT_EQ(0U, account.Used());
}

TEST_F(TrackedTest, SharedAndTrackedObjectsOutliveTheLocalBudgetTheyCameFrom) {
  using Values = std::array<uint64_t, 64>;
  struct Owned : irs::Tracked {
    Values values{};
  };
  irs::SharedBudget account{irs::gRootBudget, irs::SharedBudget::kUnlimited};
  std::shared_ptr<const Values> shared;
  std::unique_ptr<Owned> tracked;
  {
    irs::LocalBudget local{account};
    const irs::TrackedAllocator<> alloc{local};
    shared = irs::MakeTrackedShared<const Values>(alloc);
    tracked.reset(new (alloc) Owned);
  }
  EXPECT_LT(2 * sizeof(Values), account.Used());
  shared.reset();
  tracked.reset();
  EXPECT_EQ(0U, account.Used());
}

TEST_F(TrackedTest, TrackedSharedObjectsChargeObjectAndControlBlock) {
  using Values = std::array<uint64_t, 64>;
  irs::SharedBudget account{irs::gRootBudget, irs::SharedBudget::kUnlimited};
  {
    auto shared =
      irs::MakeTrackedShared<const Values>(irs::TrackedAllocator<>{account});
    EXPECT_LT(sizeof(Values), account.Used());
    const auto charged = account.Used();
    auto copy = shared;
    shared.reset();
    EXPECT_EQ(charged, account.Used());
  }
  EXPECT_EQ(0U, account.Used());
}

}  // namespace
