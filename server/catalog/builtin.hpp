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
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/types/oids.hpp"
#include "server/catalog/version.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/table_function.hpp"
#include "server/function/type_constructor.hpp"
#include "server/remote/source.hpp"

namespace duckdb {

struct GraphFunction;

}  // namespace duckdb
namespace sdb::catalog {

struct FunctionDescription {
  std::vector<duckdb::LogicalType> parameter_types;
  std::string description;
  std::vector<std::string> examples;
  std::vector<std::string> categories;
};

template<Kind K, typename Set>
struct BuiltinFunction : Definition {
  static constexpr auto kKind = K;

  Set functions;
  std::vector<FunctionDescription> descriptions;
  duckdb::RoleCapability required = duckdb::RoleCapability::None;
};

using ScalarFunctionDefinition =
  BuiltinFunction<Kind::ScalarFunction, duckdb::ScalarFunctionSet>;
using AggregateDefinition =
  BuiltinFunction<Kind::Aggregate, duckdb::AggregateFunctionSet>;
using WindowFunctionDefinition =
  BuiltinFunction<Kind::WindowFunction, duckdb::WindowFunctionSet>;
using TableFunctionDefinition =
  BuiltinFunction<Kind::TableFunction, duckdb::TableFunctionSet>;
using PragmaFunctionDefinition =
  BuiltinFunction<Kind::PragmaFunction, duckdb::PragmaFunctionSet>;

using BuiltinFunctionAxis =
  DefinitionAxis<ScalarFunctionDefinition, AggregateDefinition,
                 WindowFunctionDefinition, TableFunctionDefinition,
                 PragmaFunctionDefinition>;

struct BuiltinMacroDefinition : FunctionDefinition {
  FunctionDescription description;
};

struct GraphFunctionDefinition : Definition {
  static constexpr auto kKind = Kind::GraphFunction;

  const duckdb::GraphFunction* function = nullptr;
  ObjectPtr signature;
  ObjectPtr body;
};

struct BuiltinTypeDefinition : TypeDefinition {
  duckdb::TypeConstructorSet constructors;
};

struct CopyFormatDefinition : Definition {
  static constexpr auto kKind = Kind::CopyFormat;

  duckdb::CopyFunction function;
};

struct CollationDefinition : Definition {
  static constexpr auto kKind = Kind::Collation;

  duckdb::ScalarFunction function;
  bool combinable = false;
  bool not_required_for_equality = false;
};

struct CoordinateSystemDefinition : Definition {
  static constexpr auto kKind = Kind::CoordinateSystem;

  std::string authority;
  std::string code;
  std::string projjson;
  std::string wkt2_2019;
};

struct WrapperDefinition : Definition {
  static constexpr auto kKind = Kind::Wrapper;

  SourceKind source;
};

struct SystemTableDefinition : Definition {
  static constexpr auto kKind = Kind::SystemTable;

  std::vector<Column> columns;
  duckdb::TableFunction scan;
  bool superuser_only = false;
};

class Builtins final {
 public:
  static Builtins& Get();

  Builtins();

  Oid NewOid() noexcept { return _next++; }
  Oid AddSchema(std::string name, Oid oid);
  Oid Add(Oid schema, Kind kind, std::string name,
          std::shared_ptr<const Definition> definition, Oid oid = 0);
  Oid Add(Header header, std::shared_ptr<const Definition> definition);
  Oid AddView(Header header, std::shared_ptr<const ViewDefinition> definition,
              bool superuser_only);
  void Close();

  bool Closed() const noexcept { return static_cast<bool>(_version); }
  const CatalogVersion& Version() const noexcept {
    SDB_ASSERT(_version);
    return *_version;
  }

  const Object* Find(NameSet set, std::string_view name,
                     Oid schema = kPgCatalog) const noexcept {
    return Find(set, Kind::None, name, schema);
  }
  const Object* Find(Kind kind, std::string_view name) const noexcept {
    return Find(SetOf(kind), kind, name, kPgCatalog);
  }

  template<typename D>
  const D& Get(std::string_view name) const {
    const auto* object = Find(D::kKind, name);
    SDB_ASSERT(object);
    return object->template As<D>();
  }

 private:
  static constexpr auto kPgCatalog =
    static_cast<Oid>(irs::pg::kPgCatalogSchema);

  const Object* Find(NameSet set, Kind kind, std::string_view name,
                     Oid schema) const noexcept;

  Operations _added;
  VersionPtr _version;
  Oid _next;
};

}  // namespace sdb::catalog
