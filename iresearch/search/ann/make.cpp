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

#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/filters/query_profile.hpp"

namespace irs::ann {
namespace {

class Empty final : public Root {
 public:
  void Run(Collector&) final {}
};

}  // namespace

Root::ptr MakeEmpty(PlanMemory& memory) {
  return MakeArenaUnique<Empty>(memory);
}

Root::ptr MakeRoot(const QueryBuilder& query, const Context& ctx) {
  if (query.Kind() == QueryKind::Empty) {
    return MakeEmpty(ctx.memory);
  }
  return ProfileRoot(query, ctx, [&](const Context& profiled) {
    return query.PlanAnn(profiled);
  });
}

}  // namespace irs::ann
