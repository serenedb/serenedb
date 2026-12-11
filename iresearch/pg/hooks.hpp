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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <memory>
#include <string>
#include <string_view>

namespace duckdb {

class ClientContext;
class Vector;
struct RecursiveUnifiedVectorFormat;

}  // namespace duckdb
namespace sdb::pg {

struct Session;

using TextWrite = absl::FunctionRef<void(std::string_view)>;

struct Hooks {
  const BuiltinType* (*find_type)(duckdb::idx_t nsp,
                                  std::string_view name) = &FindBaseType;
  const Session* (*open_session)(duckdb::ClientContext* context) = nullptr;
  void (*close_session)(const Session* session) = nullptr;
  std::string_view (*reg_out)(const Session& session, RegKind kind,
                              uint64_t oid) = nullptr;
  uint64_t (*reg_in)(duckdb::ClientContext& context, RegKind kind,
                     std::string_view text) = nullptr;
  std::string (*type_name)(duckdb::ClientContext& context,
                           uint64_t oid) = nullptr;
  bool (*is_tsquery)(const duckdb::LogicalType& type) =
    [](const duckdb::LogicalType&) { return false; };
  void (*tsquery_out)(const duckdb::RecursiveUnifiedVectorFormat& value,
                      duckdb::idx_t row, TextWrite write) = nullptr;
  void (*tsquery_in)(duckdb::Vector& out, duckdb::idx_t row,
                     std::string_view text) = nullptr;
  duckdb::Value (*tsquery_value)(const duckdb::LogicalType& type,
                                 std::string_view text) = nullptr;
};

namespace detail {

extern Hooks gHooks;

}  // namespace detail

inline const Hooks& GetHooks() noexcept { return detail::gHooks; }

void SetHooks(const Hooks& hooks) noexcept;

struct SessionClose {
  void operator()(const Session* session) const noexcept {
    GetHooks().close_session(session);
  }
};

using SessionPtr = std::unique_ptr<const Session, SessionClose>;

inline SessionPtr OpenSession(duckdb::ClientContext* context) {
  return SessionPtr{GetHooks().open_session(context)};
}

}  // namespace sdb::pg
