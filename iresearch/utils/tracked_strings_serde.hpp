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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <exception>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/pg/error_mapping.hpp"
#include "iresearch/utils/serializer.hpp"

namespace irs::containers {

template<typename Context>
void SerdeWrite(Context ctx, const TrackedStrings& strings) {
  auto& sink = ctx.io();
  if constexpr (std::is_same_v<typename Context::Format, utils::TupleFormat>) {
    sink.OnListBegin(strings.size());
    for (const auto& value : strings) {
      utils::detail::WriteString(sink, value.AsView());
    }
  } else {
    sink.OnListBegin();
    bool first = true;
    for (const auto& value : strings) {
      if (!std::exchange(first, false)) {
        sink.OnSeparator();
      }
      utils::detail::WriteString(sink, value.AsView());
    }
  }
  sink.OnListEnd();
}

template<typename Context>
void SerdeRead(Context ctx, TrackedStrings& strings) {
  auto& src = ctx.io();
  strings.clear();
  if constexpr (std::is_same_v<typename Context::Format, utils::TupleFormat>) {
    const size_t count = src.OnListBegin();
    absl::Cleanup end_list = [&] { src.OnListEnd(); };
    strings.reserve(count);
    size_t i = 0;
    try {
      for (; i < count; ++i) {
        strings.push_back(std::string_view{src.ReadString()});
      }
    } catch (const std::exception& e) {
      irs::pg::ThrowWithContext(absl::StrCat("Failed to read element ", i), e);
    }
  } else {
    src.ForEachListElement([&] { strings.push_back(src.ReadStringView()); });
  }
}

}  // namespace irs::containers
