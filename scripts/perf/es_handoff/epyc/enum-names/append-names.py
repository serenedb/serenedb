"""Print a copy of the existing microbenchmark with the current response code."""
import sys
from pathlib import Path

tree = Path(sys.argv[1])
bench = (tree / "tests/bench/micro/es_bulk.cpp").read_text()
handler = (tree / "server/network/http/es/handlers.cpp").read_text()
actions = (tree / "server/connector/functions/es_actions.cpp").read_text()
assert "void BulkResponse(" not in bench


def between(text, begin, end):
    start = text.index(begin)
    return text[start:text.index(end, start)]


results = between(handler, "HttpStatus AppendWriteResult(", "constexpr size_t kBulkResponseFlushBytes")
group = handler[handler.index("yaclib::Task<> WriteGroupedBulk("):]
row = between(group, "      sb.Comma();\n    }\n", "    if (sb.Size() >= kBulkResponseFlushBytes)")
row = row.split("\n", 2)[2]
assert "AppendWriteResult" in row
switch = "std::string_view ResultName(" in actions
helper = between(actions, "std::string_view ResultName(", "template<bool Apply>") if switch else ""
act = "connector::EsActionName(item.action)" if switch else "irs::SnakeCaseName(item.action)"
res = "ResultName(item.result)" if switch else "irs::SnakeCaseName(item.result)"
meter = r'''#include <iresearch/utils/enum_name.hpp>
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "utils/json_builder.h"

namespace sdb::network::http::es {
namespace {
using connector::EsAction;
using connector::EsResult;
using connector::EsWriteItem;

OLDRESULT
HTTPRESULT
enum class Work { Action, Result, Both, Json };

template<Work work>
void BulkResponse(benchmark::State& state, bool mixed) {
  std::vector<EsWriteItem> items(500);
  constexpr EsAction actions[] = {EsAction::Index, EsAction::Create, EsAction::Index, EsAction::Delete, EsAction::Delete};
  constexpr EsResult results[] = {EsResult::Created, EsResult::Created, EsResult::Updated, EsResult::Deleted, EsResult::NotFound};
  for (size_t i = 0; i != items.size(); ++i) {
    auto& item = items[i];
    item.index = "bench";
    item.id = "FeHBIInRl6SHjH3G6wOH";
    item.action = mixed ? actions[i % 5] : EsAction::Delete;
    item.result = mixed ? results[i % 5] : EsResult::Deleted;
  }
  constexpr size_t limit = 64 << 10;
  sdb::utils::JsonBuilder sb{limit + 4096};
  for (auto _ : state) {
    sb.Clear();
    size_t bytes = 0;
    for (const auto& item : items) {
      if constexpr (work == Work::Json) {
        if (&item != &items.front()) {
          sb.Comma();
        }
ROWCODE
        if (sb.Size() >= limit) {
          bytes += sb.Size();
          benchmark::DoNotOptimize(sb.View());
          benchmark::ClobberMemory();
          sb.Clear();
        }
      } else {
        if constexpr (work != Work::Result) {
          auto name = ACTLOOKUP;
          benchmark::DoNotOptimize(name);
        }
        if constexpr (work != Work::Action) {
          auto name = RESLOOKUP;
          benchmark::DoNotOptimize(name);
        }
      }
    }
    if constexpr (work == Work::Json) {
      bytes += sb.Size();
      benchmark::DoNotOptimize(sb.View());
      benchmark::ClobberMemory();
      benchmark::DoNotOptimize(bytes);
    }
  }
  state.SetItemsProcessed(state.iterations() * items.size());
}

BENCHMARK_CAPTURE(BulkResponse<Work::Action>, action, true);
BENCHMARK_CAPTURE(BulkResponse<Work::Result>, result, true);
BENCHMARK_CAPTURE(BulkResponse<Work::Both>, names, true);
BENCHMARK_CAPTURE(BulkResponse<Work::Json>, deleted, false);
BENCHMARK_CAPTURE(BulkResponse<Work::Json>, mixed, true);
}
}
'''
meter = meter.replace("OLDRESULT", helper).replace("HTTPRESULT", results).replace("ROWCODE", row)
print(bench)
print(meter.replace("ACTLOOKUP", act).replace("RESLOOKUP", res), end="")
