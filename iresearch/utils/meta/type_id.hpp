////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <string_view>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_info.hpp"

namespace irs {

template<typename T>
constexpr std::string_view ctti() noexcept {
  return {IRS_FUNC_NAME};
}

/// @tparam T type for which one needs access meta information
/// @brief convenient helper for accessing meta information
template<typename T>
struct Type {
  /// @returns an instance of "type_info" object holding meta information of
  ///          type denoted by template parameter "T"
  static constexpr TypeInfo get() noexcept { return TypeInfo{id(), name()}; }

  /// @returns type name of a type denoted by template parameter "T"
  /// @note Do never persist type name provided by detail::ctti<T> as
  ///       it's platform dependent
  static constexpr std::string_view name() noexcept {
    if constexpr (requires { T::type_name(); }) {
      return T::type_name();
    } else {
      return ctti<T>();
    }
  }

  /// @returns type identifier of a type denoted by template parameter "T"
  static constexpr TypeInfo::type_id id() noexcept { return &get; }
};

}  // namespace irs
