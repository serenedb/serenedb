////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <type_traits>
#include <typeinfo>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"

namespace irs::utils {

[[noreturn]] void ThrowWrongCast(const std::type_info& from,
                                 const std::type_info& to);

template<typename From, typename To>
concept TypeTagged =
  !std::is_base_of_v<To, From> &&
  requires(const From& from) { from.template AllowsDownCast<To>(); };

template<typename To, typename From>
constexpr auto* downCast(From* from) noexcept(!TypeTagged<From, To>) {
  static_assert(!std::is_pointer_v<To>, "'To' shouldn't be pointer");
  static_assert(!std::is_reference_v<To>, "'To' shouldn't be reference");
  static_assert(std::is_polymorphic_v<From> || TypeTagged<From, To> ||
                  std::is_base_of_v<To, From>,
                "'From' should be polymorphic or have a type tag");
  using CastTo =
    std::conditional_t<std::is_const_v<From>, std::add_const_t<To>, To>;
#ifdef SDB_DEV
  if constexpr (std::is_polymorphic_v<From>) {
    SDB_ASSERT(!from || dynamic_cast<CastTo*>(from));
  }
#endif
  if constexpr (TypeTagged<From, To>) {
    if (from && !from->template AllowsDownCast<To>()) [[unlikely]] {
      ThrowWrongCast(typeid(*from), typeid(To));
    }
  }
  return static_cast<CastTo*>(from);
}

template<typename To, typename From>
constexpr auto& downCast(From&& from) noexcept(
  !TypeTagged<std::remove_reference_t<From>, To>) {
  return *downCast<To>(std::addressof(from));
}

template<typename To, typename From>
auto downCast(std::shared_ptr<From> from) noexcept(!TypeTagged<From, To>) {
  auto* to = downCast<To>(from.get());
  return std::shared_ptr<std::remove_pointer_t<decltype(to)>>{std::move(from),
                                                              to};
}

template<typename To, typename From>
auto downCast(std::unique_ptr<From> from) noexcept(!TypeTagged<From, To>) {
  std::unique_ptr<To> to{downCast<To>(from.get())};
  from.release();
  return to;
}

}  // namespace irs::utils
namespace duckdb {

using irs::utils::downCast;

}  // namespace duckdb
