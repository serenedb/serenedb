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

#include <memory>

#include "iresearch/search/explain/explanation.hpp"
#include "iresearch/search/explain/stats.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::explain {

TrackedUniquePtr<Explainer> MakePlan(TrackedAllocator<> account,
                                     const QueryBuilder& query,
                                     const Scorer& scorer,
                                     const StatsIndex& stats,
                                     const Filter& filter);

}  // namespace irs::explain
