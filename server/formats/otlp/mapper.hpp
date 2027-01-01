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
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "server/formats/otlp/model.hpp"

namespace sdb::otel {

// https://opentelemetry.io/docs/specs/semconv/resource/#service
inline constexpr std::string_view kServiceNameKey = "service.name";
inline constexpr std::string_view kEventNameKey = "event.name";

std::string AttributesToJson(const KeyValueList& attributes);

std::string BodyToText(const AnyValue* body);

const AnyValue* FindAttribute(const KeyValueList& attributes,
                              std::string_view key);

template<typename E>
std::string_view EnumeratorName(E value) {
  const auto name = magic_enum::enum_name(value);
  return name.empty() ? magic_enum::enum_name(E{}) : name;
}

std::string EventsToJson(const duckdb::ArenaSpan<SpanEvent>& events);

std::string LinksToJson(const duckdb::ArenaSpan<SpanLink>& links);

std::string ExemplarsToJson(const duckdb::ArenaSpan<Exemplar>& exemplars);

}  // namespace sdb::otel
