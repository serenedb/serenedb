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

#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>

#include "network/http/result_texts.h"

template<bool Reuse>
static void Returned(benchmark::State& state) {
  using namespace sdb::network::http;
  using namespace sdb::connector;
  using Ids = irs::containers::FlatHashSet<std::string_view>;
  const auto n = static_cast<size_t>(state.range(0));
  const auto stride = state.range(1);
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto result = connection.Query(absl::StrCat(
    "SELECT 'virtual-group-' || CAST(i AS VARCHAR) FROM range(", n,
    ") t(i) WHERE ",
    stride == 0 ? std::string{"false"} : absl::StrCat("i % ", stride, " = 0")));
  result->ThrowIfError();
  std::vector<std::string> storage(n);
  std::vector<EsWriteItem> items(n);
  for (size_t i = 0; i < n; ++i) {
    storage[i] = absl::StrCat("virtual-group-", i);
    items[i].id = storage[i];
  }
  for (auto _ : state) {
    Ids pending;
    std::vector<EsWriteItem*> deletes;
    for (auto& item : items) {
      if (!pending.emplace(item.id).second) {
        state.SkipWithError("duplicate key");
        break;
      }
      deletes.push_back(&item);
    }
    if constexpr (Reuse) {
      const auto count = result->RowCount();
      if (count == 0 || count == deletes.size()) {
        const auto status = count ? EsResult::Deleted : EsResult::NotFound;
        for (auto* item : deletes) {
          item->result = status;
        }
      } else {
        for (auto& chunk : result->Collection().Chunks()) {
          for (const auto id : chunk.data[0].ValidValues<duckdb::string_t>()) {
            pending.erase(id.GetValue().AsView());
          }
        }
        for (auto* item : deletes) {
          item->result =
            pending.contains(item->id) ? EsResult::NotFound : EsResult::Deleted;
        }
      }
    } else {
      const ColumnTexts ids{*result, 0, CellText::kSqlText};
      Ids found;
      found.reserve(ids.size());
      for (size_t i = 0; i < ids.size(); ++i) {
        found.emplace(ids[i]);
      }
      for (auto* item : deletes) {
        item->result =
          found.contains(item->id) ? EsResult::Deleted : EsResult::NotFound;
      }
    }
    benchmark::ClobberMemory();
  }
  for (size_t i = 0; i < n; ++i) {
    if ((items[i].result == EsResult::Deleted) !=
        bool(stride && i % stride == 0)) {
      state.SkipWithError("wrong delete status");
      break;
    }
  }
  state.SetItemsProcessed(state.iterations() * n);
}

static void ReturnSizes(benchmark::Benchmark* b) {
  b->ArgsProduct({{1, 32, 500, 2048}, {0, 1, 2}})
    ->UseRealTime()
    ->Threads(1)
    ->Threads(8);
}

BENCHMARK_TEMPLATE(Returned, false)->Apply(ReturnSizes);
BENCHMARK_TEMPLATE(Returned, true)->Apply(ReturnSizes);
