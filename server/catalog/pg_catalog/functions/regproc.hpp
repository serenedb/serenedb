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

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/system/session.hpp"
#include "server/catalog/types/logical.hpp"

namespace sdb::pg {

using OutText = std::variant<std::string_view, std::string>;

inline std::string_view AsView(const OutText& text) {
  if (const auto* view = std::get_if<std::string_view>(&text)) {
    return *view;
  }
  return *std::get_if<std::string>(&text);
}

std::string QualifiedOutName(const Session& session, catalog::Oid schema,
                             std::string_view name);

OutText FormatTypeOut(const Session& session, uint64_t oid,
                      std::optional<int32_t> typmod);
OutText FormatTypeOut(const Session& session, const duckdb::LogicalType& type);
std::string TypeIdentity(const Session& session, uint64_t oid);
std::string ProcIdentity(const Session& session, uint64_t oid);

OutText RegOut(const Session& session, irs::pg::RegKind kind, uint64_t oid);

class RegTexts final {
 public:
  RegTexts(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : _session{context, scope} {}

  std::string_view Of(irs::pg::RegKind kind, uint64_t oid);

 private:
  struct Known {
    uint64_t oid = 0;
    irs::pg::RegKind kind{};
    OutText text;
  };

  const Session _session;
  std::array<Known, 64> _known;
};

std::optional<uint64_t> RegIn(const Session& session, irs::pg::RegKind kind,
                              std::string_view text,
                              irs::pg::SqlErrorData* soft_error);

bool TypeExists(const Session& session, uint64_t oid);

std::optional<bool> RelationIsVisible(const Session& session, uint64_t oid);
std::optional<bool> TypeIsVisible(const Session& session, uint64_t oid);
std::optional<bool> FunctionIsVisible(const Session& session, uint64_t oid);
std::optional<bool> CollationIsVisible(const Session& session, uint64_t oid);
std::optional<bool> DictionaryIsVisible(const Session& session, uint64_t oid);

}  // namespace sdb::pg
