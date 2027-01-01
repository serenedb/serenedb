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

#include <absl/algorithm/container.h>

#include <iterator>
#include <memory>
#include <type_traits>
#include <utility>

namespace irs {
namespace detail {

template<typename Element>
constexpr auto* PointerTo(Element& element) {
  if constexpr (std::is_pointer_v<std::remove_cv_t<Element>>) {
    return element;
  } else if constexpr (requires {
                         typename Element::element_type;
                         element.get();
                       }) {
    return element.get();
  } else {
    return std::addressof(element);
  }
}

}  // namespace detail

//! What a map holds under the key, or nullptr. A map of pointers gives the
//! object that its value points to.
template<typename Map, typename Key>
constexpr auto* FindIn(Map&& map, Key&& key) {
  const auto it = map.find(std::forward<Key>(key));
  return it == map.end() ? nullptr : detail::PointerTo(it->second);
}

//! The first element that matches, or nullptr. A range of pointers gives the
//! object that its element points to.
template<typename Range, typename Matches>
constexpr auto* FindIf(Range&& range, Matches&& matches) {
  const auto it = absl::c_find_if(range, std::forward<Matches>(matches));
  return it == std::end(range) ? nullptr : detail::PointerTo(*it);
}

//! The first element with the given value in a member, or nullptr
template<typename Range, typename Element, typename Member, typename Value>
constexpr auto* FindBy(Range&& range, Member Element::* member,
                       const Value& value) {
  return FindIf(
    range, [&](const Element& element) { return element.*member == value; });
}

}  // namespace irs
