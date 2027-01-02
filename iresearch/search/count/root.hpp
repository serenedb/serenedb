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

#include <cstdint>
#include <memory>

#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/plan/table_filter.hpp"

namespace irs::count {

struct Root;

struct Context {
  using Root = count::Root;

  detail::TableFilter* table = nullptr;
  detail::FoldReach span = 0;
  bool partial = false;
};

struct Root {
  using ptr = std::unique_ptr<Root>;

  virtual ~Root() = default;

  virtual uint64_t Run(doc_id_t min, doc_id_t max) = 0;

  virtual uint64_t Finish() { return 0; }

  virtual bool KnowsWhole() const noexcept { return false; }
};

}  // namespace irs::count
