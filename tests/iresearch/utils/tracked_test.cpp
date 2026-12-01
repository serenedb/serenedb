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
#include <zxc_buffer.h>
#include <zxc_constants.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/types/vector_cache.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/storage/block_manager.hpp>
#include <duckdb/storage/buffer/block_handle.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <iresearch/formats/column/codecs/bytes/lz4.hpp>
#include <iresearch/formats/column/codecs/bytes/zstd.hpp>
#include <iresearch/formats/column/codecs/bytes/zxc.hpp>
#include <iresearch/formats/column/codecs/text/fsst.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/ivf/clustering.hpp>
#include <iresearch/index/index_writer.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/search/ann/shared_floor.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/search/detail/compiled_phrase.hpp>
#include <iresearch/search/detail/multiterm_collector.hpp>
#include <iresearch/search/detail/stats_arena.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/utils/containers/bitset.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/huge_page_allocator.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/tracked.hpp>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/test_index_writer.hpp"
#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

constexpr size_t kMiB = size_t{1} << 20;
constexpr irs::field_id kName = 1;

irs::CompositeReader BuildTermIndex(const tests::IndexDir& dir,
                                    irs::doc_id_t n) {
  auto writer = tests::IndexWriter::Make(dir, tests::kOmCreate,
                                         irs::tests::DefaultWriterOptions());
  EXPECT_NE(nullptr, writer);
  {
    auto trx = writer->GetBatch();
    for (irs::doc_id_t i = 0; i < n; ++i) {
      const duckdb::string_t value{i % 3 == 0 ? "b" : "a", 1};
      auto doc = trx.Insert();
      const auto d = doc.DocId();
      EXPECT_TRUE(doc.WithField(
        kName, irs::StringLayout::kStrings, irs::IndexFeatures::Freq,
        [&](irs::FieldInverter& field) {
          return field.InvertKeywords([&](auto&& emit) { emit(value, d); });
        }));
    }
    trx.Commit();
  }
  writer->RefreshCommit();
  return writer->GetSnapshot();
}

struct Counted : irs::memory::Managed {
  explicit Counted(int& destroyed) noexcept : destroyed{destroyed} {}
  ~Counted() override { ++destroyed; }

  int& destroyed;
};

duckdb::BufferManager& Manager() {
  return duckdb::BufferManager::GetBufferManager(
    irs::DuckDBEngine::Instance().instance());
}

class MemoryLimit {
 public:
  explicit MemoryLimit(size_t headroom) : _old{Manager().GetMaxMemory()} {
    Manager().SetMemoryLimit(Manager().GetUsedMemory() + headroom);
  }
  ~MemoryLimit() { Manager().SetMemoryLimit(_old); }

 private:
  size_t _old;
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

TEST(TrackedTest, QueriesAndPlansChargePerArenaBlock) {
  if constexpr (irs::kArenaRewindFrees) {
    GTEST_SKIP();
  }
  const auto base = TrackedMemory();
  {
    irs::QueryMemory query_memory;
    irs::PlanMemory plan_memory;
    const auto& segment = irs::SubReader::empty();
    const auto build = [&] {
      irs::QueryBuilder::ptr query =
        query_memory.Make<irs::AllQuery>(segment, 1.f);
      auto node = query->PlanLead({.memory = plan_memory});
      EXPECT_TRUE(node);
      return std::pair{std::move(query), std::move(node)};
    };
    {
      auto first = build();
      EXPECT_LT(base, TrackedMemory());
    }
    query_memory.Rewind();
    plan_memory.Rewind();
    const auto warm = TrackedMemory();
    for (int segment_no = 0; segment_no != 4; ++segment_no) {
      {
        auto next = build();
        EXPECT_EQ(warm, TrackedMemory());
      }
      query_memory.Rewind();
      plan_memory.Rewind();
    }
    EXPECT_EQ(warm, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ReplanningAfterRewindChargesNothing) {
  if constexpr (irs::kArenaRewindFrees) {
    GTEST_SKIP();
  }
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
  irs::StatsArena stats;
  irs::PreparedCollector collector{filter, scorer, stats, 1};
  irs::QueryMemory query_memory;
  const auto query = filter.PrepareSegment(
    segment, {.memory = query_memory, .collector = collector.Get()});
  collector.Finish();
  ASSERT_NE(nullptr, query);

  irs::PlanMemory plan_memory;
  irs::ColumnArgsFetcher fetcher;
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

TEST(TrackedTest, ArenaObjectsAreDestroyedOnceByTheirOwner) {
  int destroyed = 0;
  irs::PlanMemory plan_memory;
  {
    auto first = plan_memory.Make<Counted>(destroyed);
    auto second = plan_memory.Make<Counted>(destroyed);
    EXPECT_EQ(0, destroyed);
    first.reset();
    EXPECT_EQ(1, destroyed);
  }
  EXPECT_EQ(2, destroyed);
  plan_memory.Rewind();
  EXPECT_EQ(2, destroyed);

  irs::QueryMemory query_memory;
  {
    auto query = query_memory.Make<Counted>(destroyed);
    EXPECT_EQ(2, destroyed);
  }
  EXPECT_EQ(3, destroyed);
  query_memory.Rewind();
  EXPECT_EQ(3, destroyed);

  auto reused = plan_memory.Make<Counted>(destroyed);
  reused.reset();
  EXPECT_EQ(4, destroyed);
}

TEST(TrackedTest, ArenaAlignsOverAlignedObjects) {
  struct alignas(64) Wide {
    uint8_t bytes[64];
  };
  irs::LocalBudget budget;
  irs::MemoryArena arena{irs::TrackedAllocator<>{budget}};
  arena.Allocate(3, 1);
  auto* wide = arena.Allocate<Wide>(2);
  EXPECT_EQ(0, reinterpret_cast<uintptr_t>(wide) % alignof(Wide));
  irs::memory::ArenaVector<Wide> vector{arena};
  vector.resize(3);
  EXPECT_EQ(0, reinterpret_cast<uintptr_t>(vector.data()) % alignof(Wide));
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
    auto* data = allocator.AllocateData(kMiB);
    EXPECT_EQ(base + kMiB, TrackedMemory());
    data = allocator.ReallocateData(data, kMiB, 4 * kMiB);
    EXPECT_EQ(base + 4 * kMiB, TrackedMemory());
    data = allocator.ReallocateData(data, 4 * kMiB, kMiB / 2);
    allocator.FreeData(data, kMiB / 2);
    EXPECT_EQ(base + 4 * kMiB, TrackedMemory());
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
    kept.reserve(kMiB);
    {
      irs::TrackedVector<uint8_t> large{irs::TrackedAllocator<>{budget}};
      large.reserve(16 * kMiB);
    }
    EXPECT_EQ(base + 17 * kMiB, TrackedMemory());
    {
      irs::TrackedVector<uint8_t> larger{irs::TrackedAllocator<>{budget}};
      larger.reserve(16 * kMiB + 1);
      EXPECT_EQ(base + 25 * kMiB, TrackedMemory());
    }
    EXPECT_EQ(base + kMiB, TrackedMemory());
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
      large.reserve(4 * kMiB);
    }
    EXPECT_EQ(base + 5 * kMiB, TrackedMemory());
    budget.Trim();
    EXPECT_EQ(base + kMiB, TrackedMemory());
    budget.Trim();
    EXPECT_EQ(base + kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, TrackedBitsetChargesItsWords) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::BasicDynamicBitset<irs::TrackedAllocator<size_t>> bits{
      irs::TrackedAllocator<>{budget}};
    bits.reset(8 * 64 * 1024);
    EXPECT_EQ(base + 64 * 1024, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, MultiTermCollectorChargesItsTerms) {
  constexpr uint32_t kTerms = 1 << 16;
  const auto base = TrackedMemory();
  {
    const irs::BM25 scorer;
    irs::StatsArena stats;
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
    irs::StatsArena stats;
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
      warm.reserve(8 * kMiB);
    }
    EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
    {
      irs::TrackedVector<uint64_t> values{
        irs::TrackedAllocator<uint64_t>{budget}};
      values.reserve(kMiB / 2);
      EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
      irs::TrackedVector<uint64_t> moved{std::move(values)};
      EXPECT_EQ(&budget, &moved.get_allocator().Budget());
      irs::TrackedVector<uint64_t> copied{moved};
      EXPECT_EQ(&budget, &copied.get_allocator().Budget());
    }
    EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetOverflowChargesThePool) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    budget.Charge(4 * kMiB);
    EXPECT_EQ(base + 4 * kMiB, TrackedMemory());
    budget.Free(4 * kMiB);
    EXPECT_EQ(base + 4 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetChargesItsSessionOnlyForWhatItHolds) {
  const auto base = TrackedMemory();
  irs::MemoryBudget session{irs::MemoryBudget::kUnlimited - 1};
  {
    irs::LocalBudget budget{session};
    budget.Charge(3 * kMiB);
    EXPECT_EQ(3 * kMiB, session.Used());
    EXPECT_EQ(base + 3 * kMiB, TrackedMemory());
    budget.Free(3 * kMiB);
    EXPECT_EQ(3 * kMiB, session.Used());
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

TEST(TrackedTest, SessionRefusesPastItsLimit) {
  const auto base = TrackedMemory();
  {
    irs::MemoryBudget session{kMiB};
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
    budget.Charge(kMiB);
    EXPECT_EQ(base + kMiB, TrackedMemory());
    budget.Charge(1);
    EXPECT_EQ(base + 2 * kMiB, TrackedMemory());
    budget.Charge(31 * kMiB);
    EXPECT_EQ(base + 32 * kMiB + 1, TrackedMemory());
    budget.Charge(1);
    EXPECT_EQ(base + 40 * kMiB + 1, TrackedMemory());
    budget.Free(32 * kMiB + 2);
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BudgetTakesOnlyItsShortfallAtTheLimit) {
  irs::MemoryBudget session{2 * kMiB};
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
      warm.reserve(8 * kMiB);
    }
    MemoryLimit limit{0};
    EXPECT_THROW(empty.Charge(kMiB), duckdb::OutOfMemoryException);
    EXPECT_THROW(budget.Charge(16 * kMiB), duckdb::OutOfMemoryException);
    EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
    irs::TrackedVector<uint64_t> array(kMiB / 2,
                                       irs::TrackedAllocator<uint64_t>{budget});
    auto allocator = irs::DuckAllocator(irs::TrackedAllocator<>{budget});
    auto* data = allocator.AllocateData(2 * kMiB);
    allocator.FreeData(data, 2 * kMiB);
    EXPECT_EQ(base + 8 * kMiB, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, BufferAllocatorReallocOverTheLimitThrows) {
  auto& allocator =
    duckdb::BufferAllocator::Get(irs::DuckDBEngine::Instance().instance());
  MemoryLimit limit{16 * kMiB};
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

TEST(TrackedTest, RootVectorStaysCountedWhileReferenced) {
  const std::string text(1024, 'x');
  const auto base = TrackedMemory();
  {
    duckdb::Vector kept{duckdb::LogicalType::VARCHAR, nullptr};
    {
      duckdb::Vector owner{duckdb::VectorCache{
        duckdb::BufferAllocator::Get(irs::DuckDBEngine::Instance().instance()),
        duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE}};
      auto* values =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(owner);
      for (duckdb::idx_t i = 0; i != STANDARD_VECTOR_SIZE; ++i) {
        values[i] = duckdb::StringVector::AddString(owner, text);
      }
      duckdb::FlatVector::SetSize(owner, STANDARD_VECTOR_SIZE);
      EXPECT_LE(base + static_cast<int64_t>(STANDARD_VECTOR_SIZE * text.size()),
                TrackedMemory());
      kept.Reference(owner);
    }
    EXPECT_LE(base + static_cast<int64_t>(STANDARD_VECTOR_SIZE * text.size()),
              TrackedMemory());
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

std::vector<duckdb::string_t> Views(const std::vector<std::string>& texts) {
  std::vector<duckdb::string_t> views;
  views.reserve(texts.size());
  for (const auto& text : texts) {
    views.emplace_back(text.data(), static_cast<uint32_t>(text.size()));
  }
  return views;
}

TEST(TrackedTest, FsstEncoderChargesItsTables) {
  namespace fsst = irs::codecs::text::fsst;
  const auto texts = Texts(4096, 64);
  const auto views = Views(texts);
  const std::vector<uint32_t> skip(views.size(), 0);
  std::vector<uint32_t> lengths(views.size());
  std::string out(4 * 64 * views.size(), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    fsst::Encoder<fsst::Fsst8> encoder{irs::TrackedAllocator<>{budget}};
    encoder.Encode(views, skip, out.data(), out.size(), lengths);
    EXPECT_LE(base + int64_t{768 << 10}, TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, FsstEncoderOverTheLimitThrows) {
  namespace fsst = irs::codecs::text::fsst;
  const auto texts = Texts(4096, 64);
  const auto views = Views(texts);
  const std::vector<uint32_t> skip(views.size(), 0);
  std::vector<uint32_t> lengths(views.size());
  std::string out(4 * 64 * views.size(), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    fsst::Encoder<fsst::Fsst8> encoder{irs::TrackedAllocator<>{budget}};
    MemoryLimit limit{256 << 10};
    EXPECT_THROW(encoder.Encode(views, skip, out.data(), out.size(), lengths),
                 duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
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
  const auto expand = [&](irs::TrackedAllocator<> alloc) {
    irs::ExpandedTerms expanded;
    expanded.emplace_back(alloc);
    auto& terms = expanded.emplace_back(alloc);
    for (size_t i = 0; i != kTerms; ++i) {
      const auto term = absl::StrCat("expanded_with_a_long_suffix_", i);
      terms.emplace_back(irs::ViewCast<irs::byte_type>(std::string_view{term}),
                         alloc);
    }
    return expanded;
  };
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    const irs::TrackedAllocator<> alloc{budget};
    auto expanded = expand(alloc);
    const auto before = TrackedMemory();
    const irs::CompiledPhrase compiled{phrase, std::move(expanded), {}, alloc};
    EXPECT_EQ(kTerms + 1, compiled.accept.Size());
    EXPECT_GT(TrackedMemory(), before);
  }
  EXPECT_EQ(base, TrackedMemory());
  {
    irs::LocalBudget terms_budget;
    auto expanded = expand(irs::TrackedAllocator<>{terms_budget});
    MemoryLimit limit{kMiB / 4};
    irs::LocalBudget budget;
    EXPECT_THROW(
      (irs::CompiledPhrase{
        phrase, std::move(expanded), {}, irs::TrackedAllocator<>{budget}}),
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

TEST(TrackedTest, ZxcContextIsCharged) {
  const auto raw = absl::StrJoin(Texts(1024, 64), "");
  std::string out(irs::codecs::Zxc::Bound(raw.size()), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::codecs::Zxc::Compressor compressor{irs::TrackedAllocator<>{budget}, 3};
    compressor.Compress(raw.data(), raw.size(), out.data(), out.size());
    EXPECT_LE(base + static_cast<int64_t>(
                       zxc_estimate_cctx_size(ZXC_BLOCK_SIZE_DEFAULT, 3)),
              TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TrackedTest, ZxcOverTheLimitThrowsOutOfMemory) {
  const auto raw = absl::StrJoin(Texts(1024, 64), "");
  std::string out(irs::codecs::Zxc::Bound(raw.size()), '\0');
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget;
    irs::codecs::Zxc::Compressor compressor{irs::TrackedAllocator<>{budget}, 3};
    MemoryLimit limit{kMiB / 8};
    EXPECT_THROW(
      compressor.Compress(raw.data(), raw.size(), out.data(), out.size()),
      duckdb::OutOfMemoryException);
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

}  // namespace
