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

#include <simdjson.h>

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <variant>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/simdjson_sink.hpp"
#include "iresearch/utils/serializer/serde.hpp"

namespace sdb::network::http::mcp {

struct RpcId {
  bool present = false;
  std::variant<std::monostate, int64_t, std::string> value;
};

template<typename Context>
  requires requires(Context ctx) { ctx.io().Type(); }
void SerdeRead(Context ctx, RpcId& id) {
  using JsonType = utils::JsonSource::JsonType;
  id.present = true;
  switch (ctx.io().Type()) {
    case JsonType::string:
      id.value = ctx.io().ReadString();
      return;
    case JsonType::number:
      id.value = ctx.io().ReadSignedInt64();
      return;
    case JsonType::null:
      id.value = std::monostate{};
      return;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("id must be a string, a number or null"));
  }
}

template<typename Context>
  requires requires(Context ctx) { ctx.io().WriteNull(); }
void SerdeWrite(Context ctx, const RpcId& id) {
  std::visit(
    [&]<typename V>(const V& v) {
      if constexpr (std::is_same_v<V, std::monostate>) {
        ctx.io().WriteNull();
      } else if constexpr (std::is_same_v<V, int64_t>) {
        ctx.io().WriteValue(v);
      } else {
        ctx.io().WriteValue(std::string_view{v});
      }
    },
    id.value);
}

using EmptyObject = std::map<std::string, bool>;

template<typename T>
std::string ToJson(const T& value) {
  sdb::utils::JsonBuilder sb;
  utils::JsonSink sink{sb};
  irs::utils::WriteObject(sink, value);
  return std::string{sb.View()};
}

}  // namespace sdb::network::http::mcp
