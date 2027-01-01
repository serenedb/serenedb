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

#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "iresearch/utils/json/document.hpp"
#include "server/formats/arena_span.hpp"
#include "server/formats/otlp/model.hpp"

namespace sdb::otel {

// https://opentelemetry.io/docs/specs/semconv/resource/#service
inline constexpr std::string_view kServiceNameKey = "service.name";
inline constexpr std::string_view kEventNameKey = "event.name";

void WriteAttributes(duckdb::JSONStringWriter& json,
                     const KeyValueList& attributes);

std::string_view BodyText(const AnyValue* body, duckdb::JSONStringWriter& json);

const AnyValue* FindAttribute(const KeyValueList& attributes,
                              std::string_view key);

template<typename E>
std::string_view EnumeratorName(E value) {
  const auto name = magic_enum::enum_name(value);
  return name.empty() ? magic_enum::enum_name(E{}) : name;
}

void WriteEvents(duckdb::JSONStringWriter& json,
                 const duckdb::ArenaSpan<SpanEvent>& events);

void WriteLinks(duckdb::JSONStringWriter& json,
                const duckdb::ArenaSpan<SpanLink>& links);

void WriteExemplars(duckdb::JSONStringWriter& json,
                    const duckdb::ArenaSpan<Exemplar>& exemplars);

}  // namespace sdb::otel
