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
#include <utility>

#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/plan/make_query.hpp"
#include "iresearch/search/plan/scored_context.hpp"

namespace irs::detail {

template<typename Root, template<typename> typename Impl,
         template<typename> typename ConstantScoredImpl>
struct NodeFamily {
  using Result = typename Root::ptr;

  template<typename Node, typename Context, typename... Args>
  static Result Docs(const Context&, Args&&... args) {
    return std::make_unique<Impl<Node>>(std::forward<Args>(args)...);
  }

  template<typename Node, typename Context, typename... Args>
  static Result Constant(const Context&, score_t value, Args&&... args) {
    return std::make_unique<ConstantScoredImpl<Node>>(
      value, std::forward<Args>(args)...);
  }

  template<typename Node, typename Context, typename... Args>
  static Result Scored(const Context&, Args&&... args) {
    return std::make_unique<Impl<Node>>(std::forward<Args>(args)...);
  }
};

}  // namespace irs::detail
