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
#include <absl/strings/str_format.h>
#include <benchmark/benchmark.h>

#include <cstdint>
#include <cstdlib>
#include <iresearch/common/operator/comparison_operators.hpp>
#include <iresearch/common/sorting/row_sort.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/function/create_sort_key.hpp>
#include <map>
#include <memory>
#include <random>
#include <vector>

namespace {

enum class Keys : int64_t {
  Random,
  Sorted,
  RowIds,
  Pairs,
  Text,
};

struct Input {
  duckdb::vector<duckdb::LogicalType> types;
  duckdb::DataChunk ids;
};

duckdb::vector<duckdb::OrderModifiers> Modifiers(size_t columns) {
  duckdb::vector<duckdb::OrderModifiers> modifiers;
  for (size_t i = 0; i < columns; ++i) {
    modifiers.emplace_back(duckdb::OrderType::ASCENDING,
                           duckdb::OrderByNullType::NULLS_LAST);
  }
  return modifiers;
}

std::unique_ptr<Input> MakeInput(Keys keys, uint64_t n) {
  auto input = std::make_unique<Input>();
  std::mt19937_64 rng{42};
  std::vector<uint64_t> perm(n);
  absl::c_iota(perm, uint64_t{0});
  if (keys != Keys::Sorted) {
    std::shuffle(perm.begin(), perm.end(), rng);
  }
  switch (keys) {
    case Keys::Random:
    case Keys::Sorted:
    case Keys::RowIds:
      input->types = {duckdb::LogicalType::BIGINT};
      break;
    case Keys::Pairs:
      input->types = {duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT};
      break;
    case Keys::Text:
      input->types = {duckdb::LogicalType::VARCHAR};
      break;
  }
  input->ids.Initialize(duckdb::Allocator::DefaultAllocator(), input->types,
                        n);
  auto& first = input->ids.data[0];
  switch (keys) {
    case Keys::Random: {
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(first);
      for (uint64_t i = 0; i < n; ++i) {
        data[i] =
          static_cast<int64_t>((perm[i] * 0x9E3779B97F4A7C15ULL) >> 2);
      }
      break;
    }
    case Keys::Sorted: {
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(first);
      for (uint64_t i = 0; i < n; ++i) {
        data[i] = static_cast<int64_t>(perm[i]);
      }
      break;
    }
    case Keys::RowIds: {
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(first);
      for (uint64_t i = 0; i < n; ++i) {
        data[i] = static_cast<int64_t>(((perm[i] % 8) << 32) | (perm[i] / 8));
      }
      break;
    }
    case Keys::Pairs: {
      auto* a = duckdb::FlatVector::GetDataMutable<int64_t>(first);
      auto* b = duckdb::FlatVector::GetDataMutable<int64_t>(input->ids.data[1]);
      for (uint64_t i = 0; i < n; ++i) {
        a[i] = static_cast<int64_t>(perm[i] % 16);
        b[i] = static_cast<int64_t>(perm[i] / 16);
      }
      break;
    }
    case Keys::Text: {
      auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(first);
      for (uint64_t i = 0; i < n; ++i) {
        data[i] = duckdb::StringVector::AddString(
          first, absl::StrFormat("row-%016d", perm[i]));
      }
      break;
    }
  }
  input->ids.SetCardinalityUnsafe(n);
  return input;
}

Input& Cached(Keys keys, uint64_t n) {
  static std::map<std::pair<Keys, uint64_t>, std::unique_ptr<Input>> inputs;
  auto& input = inputs[{keys, n}];
  if (!input) {
    input = MakeInput(keys, n);
  }
  return *input;
}

void SortByBlobs(Input& input, duckdb::vector<duckdb::sel_t>& order) {
  const auto n = input.ids.size();
  duckdb::Vector keys{duckdb::LogicalType::BLOB, n};
  duckdb::CreateSortKeyHelpers::CreateSortKey(
    input.ids, Modifiers(input.types.size()), keys);
  const auto* key_data = duckdb::FlatVector::GetData<duckdb::string_t>(keys);
  order.resize(n);
  absl::c_iota(order, duckdb::sel_t{0});
  absl::c_sort(order, [&](duckdb::sel_t a, duckdb::sel_t b) {
    return duckdb::LessThan::Operation(key_data[a], key_data[b]);
  });
}

void SortByRows(Input& input, duckdb::vector<duckdb::sel_t>& order) {
  const auto n = input.ids.size();
  duckdb::RowSort sort{input.types, Modifiers(input.types.size()), n};
  sort.Append(input.ids);
  order.resize(n);
  sort.Sort(order);
}

void CheckSame(Input& input) {
  duckdb::vector<duckdb::sel_t> blobs;
  duckdb::vector<duckdb::sel_t> rows;
  SortByBlobs(input, blobs);
  SortByRows(input, rows);
  if (blobs != rows) {
    std::abort();
  }
}

template<void (*kSort)(Input&, duckdb::vector<duckdb::sel_t>&)>
void BmSort(benchmark::State& state) {
  auto& input = Cached(static_cast<Keys>(state.range(0)),
                       static_cast<uint64_t>(state.range(1)));
  CheckSame(input);
  duckdb::vector<duckdb::sel_t> order;
  for (auto _ : state) {
    kSort(input, order);
    benchmark::DoNotOptimize(order.data());
    benchmark::ClobberMemory();
  }
  state.SetItemsProcessed(state.iterations() * state.range(1));
}

void Args(benchmark::internal::Benchmark* b) {
  for (const auto keys :
       {Keys::Random, Keys::Sorted, Keys::RowIds, Keys::Pairs, Keys::Text}) {
    for (const int64_t n : {1 << 10, 1 << 14, 1 << 18, 1 << 22}) {
      b->Args({static_cast<int64_t>(keys), n});
    }
  }
  b->ArgNames({"keys", "n"})->Unit(benchmark::kMicrosecond);
}

BENCHMARK(BmSort<SortByBlobs>)->Name("Blobs")->Apply(Args);
BENCHMARK(BmSort<SortByRows>)->Name("RowSort")->Apply(Args);

}  // namespace
