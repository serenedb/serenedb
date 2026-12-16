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

#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/make.hpp"
#include "iresearch/search/detail/exact_scan.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace irs::count {
namespace {

template<bool Floored>
class ExactCount : public Root {
 public:
  ExactCount(const ExactVectorQuery& query, detail::TableFilter* table)
    : _scanner{query, true}, _table{table} {}

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    doc_id_t docs[irs::detail::ExactScanner<Floored>::kRun];
    score_t dists[irs::detail::ExactScanner<Floored>::kRun];
    _scanner.Reset(min, max);
    uint64_t count = 0;
    for (;;) {
      auto n = _scanner.NextMatches(docs, dists);
      if (n == 0) {
        return count;
      }
      if (_table) {
        n = _table->Narrow(docs, nullptr, n);
      }
      count += n;
    }
  }

 private:
  irs::detail::ExactScanner<Floored> _scanner;
  detail::TableFilter* _table;
};

}  // namespace

Root::ptr Family::Make(const ExactVectorQuery& query, const Context& ctx) {
  return Resolve(
    query.FloorMode() != VectorFloor::None, [&]<bool Floored>() -> Root::ptr {
      return memory::make_managed<ExactCount<Floored>>(query, ctx.table);
    });
}

}  // namespace irs::count
