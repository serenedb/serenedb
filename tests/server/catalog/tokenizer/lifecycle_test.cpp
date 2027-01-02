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

#include <atomic>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/catalog/tokenizer/pool.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/catalog/tokenizer/bound_config.hpp"
#include "tests/server/catalog/tokenizer/fuzz_checks.hpp"
#include "tests/server/catalog/tokenizer/fuzz_corpus.hpp"
#include "tests/server/catalog/tokenizer/fuzz_specs.hpp"

namespace {

using namespace tests::fuzz;
using irs::analysis::TokenizerPool;

std::shared_ptr<TokenizerPool> GetPool(std::string_view key, const Spec& spec,
                                       duckdb::ClientContext& ctx) {
  return TokenizerPool::Get(key, [&] {
    return tests::Bound(spec.config(), duckdb::LogicalType{spec.input}, ctx);
  });
}

std::vector<Result> Drive(irs::analysis::Tokenizer& tokenizer,
                          std::span<const std::string> values,
                          irs::TokenLayout layout) {
  std::vector<Result> out;
  out.reserve(values.size());
  for (const auto& v : values) {
    out.push_back(AnalyzeValue(tokenizer, v, layout));
  }
  return out;
}

void ExpectSame(std::span<const Result> want, std::span<const Result> got,
                std::string_view what) {
  ASSERT_EQ(want.size(), got.size()) << what;
  for (size_t i = 0; i < want.size(); ++i) {
    ASSERT_EQ(want[i].ok, got[i].ok) << what << " value " << i;
    ASSERT_EQ(want[i].tokens.size(), got[i].tokens.size())
      << what << " value " << i;
    for (size_t k = 0; k < want[i].tokens.size(); ++k) {
      ASSERT_EQ(want[i].tokens[k], got[i].tokens[k])
        << what << " value " << i << " token " << k;
    }
    ASSERT_EQ(want[i].store, got[i].store) << what << " value " << i;
  }
}

}  // namespace

TEST(TokenizerLifecycle, PooledInstancesStayEquivalent) {
  duckdb::GlobalObjectCache::Get().EvictToReduceMemory(size_t{1} << 40);
  size_t pool_id = 0;

  for (const auto* spec : SelectedSpecs()) {
    SCOPED_TRACE(spec->name);
    const auto values = SpecCorpus(*spec, Seed(), 48);

    auto conn = Connect();
    auto pool = GetPool(std::to_string(pool_id++), *spec, *conn.context);
    ASSERT_TRUE(pool);
    ASSERT_EQ(0u, pool->IdleCount());

    auto first = TokenizerPool::Acquire(pool, *conn.context);
    ASSERT_NE(nullptr, first);
    const auto layout = DeclaredLayouts(first->Traits()).back();
    const auto baseline = Drive(*first, values, layout);

    auto* raw = first.get();
    const auto idle_memory = [] {
      return duckdb::BufferPool::Get().GetTagMemory(
        duckdb::MemoryTag::OBJECT_CACHE);
    };
    const auto before = idle_memory();
    first.reset();
    ASSERT_EQ(1u, pool->IdleCount());
    EXPECT_EQ(before + raw->UnaccountedMemory(), idle_memory());

    for (size_t round = 0; round < 3; ++round) {
      const auto borrowed = TokenizerPool::Acquire(pool, *conn.context);
      ASSERT_EQ(raw, borrowed.get())
        << "the pool handed back a different instance";
      EXPECT_EQ(before, idle_memory());
      const auto after = Drive(*borrowed, values, layout);
      ASSERT_NO_FATAL_FAILURE(
        ExpectSame(baseline, after, "recycled through the pool"));
    }
    ASSERT_EQ(1u, pool->IdleCount());
  }
}

TEST(TokenizerLifecycle, PoolCapDropsExcessInstances) {
  const auto* spec = SelectedSpecs().front();
  auto conn = Connect();
  const auto pool = std::make_shared<TokenizerPool>(
    tests::Bound(spec->config(), duckdb::LogicalType{spec->input},
                 *conn.context),
    2);
  std::vector<TokenizerPool::Lease> leases;
  for (size_t i = 0; i < 5; ++i) {
    leases.push_back(TokenizerPool::Acquire(pool, *conn.context));
  }
  leases.clear();
  EXPECT_EQ(2u, pool->IdleCount());
}

TEST(TokenizerLifecycle, AnInstanceThePoolCannotChargeIsDropped) {
  auto conn = Connect();
  auto& root = duckdb::BufferPool::Get().Root();
  for (const auto* spec : SelectedSpecs()) {
    const auto pool = std::make_shared<TokenizerPool>(
      tests::Bound(spec->config(), duckdb::LogicalType{spec->input},
                   *conn.context),
      1);
    auto lease = TokenizerPool::Acquire(pool, *conn.context);
    if (!lease->UnaccountedMemory()) {
      continue;
    }
    const auto excess = root.Limit() - root.Used() + 1;
    root.Overdraw(excess);
    const absl::Cleanup restore = [&] { root.Free(excess); };
    lease.reset();
    EXPECT_EQ(0u, pool->IdleCount());
    return;
  }
  FAIL() << "no tokenizer needs an idle memory reservation";
}

TEST(TokenizerLifecycle, OnePoolPerDictionaryAcrossThreads) {
  const auto* spec = SelectedSpecs().front();
  const auto values = SpecCorpus(*spec, Seed(), 32);

  auto conn = Connect();
  auto reference = Make(*spec, *conn.context);
  ASSERT_NE(nullptr, reference);
  const auto layout = DeclaredLayouts(reference->Traits()).back();
  const auto baseline = Drive(*reference, values, layout);

  const auto threads =
    std::max<unsigned>(2, std::thread::hardware_concurrency());
  std::atomic<size_t> failures{0};
  std::vector<std::thread> pool_threads;
  for (unsigned t = 0; t < threads; ++t) {
    pool_threads.emplace_back([&] {
      auto worker_conn = Connect();
      auto pool = GetPool("shared", *spec, *worker_conn.context);
      if (!pool) {
        ++failures;
        return;
      }
      for (size_t round = 0; round < 8; ++round) {
        const auto borrowed =
          TokenizerPool::Acquire(pool, *worker_conn.context);
        const auto got = Drive(*borrowed, values, layout);
        if (got.size() != baseline.size()) {
          ++failures;
          return;
        }
        for (size_t i = 0; i < got.size(); ++i) {
          if (got[i].ok != baseline[i].ok ||
              got[i].tokens.size() != baseline[i].tokens.size()) {
            ++failures;
            return;
          }
          for (size_t k = 0; k < got[i].tokens.size(); ++k) {
            if (!(got[i].tokens[k] == baseline[i].tokens[k])) {
              ++failures;
              return;
            }
          }
        }
      }
    });
  }
  for (auto& thread : pool_threads) {
    thread.join();
  }
  EXPECT_EQ(0u, failures.load());
}
