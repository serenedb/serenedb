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
#include <utility>

#include "iresearch/search/plan/table_filter.hpp"

namespace irs {

template<template<typename...> typename Shape, typename... Parts,
         typename Context, typename... Args>
typename Context::Root::ptr MakeShape(const Context& ctx, Args&&... args) {
  using Result = typename Context::Root::ptr;
  if constexpr (requires { ctx.table; }) {
    return detail::WithTable(ctx.table, [&](auto table) -> Result {
      return std::make_unique<Shape<Parts..., decltype(table)>>(
        table, std::forward<Args>(args)...);
    });
  } else {
    return std::make_unique<Shape<Parts...>>(std::forward<Args>(args)...);
  }
}

}  // namespace irs
