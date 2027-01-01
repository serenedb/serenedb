////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"

namespace duckdb {

//------------------------------------------------------------------------------
// Function Builder
//------------------------------------------------------------------------------

class ScalarFunctionBuilder;
class AggregateFunctionBuilder;

class FunctionBuilder {
 public:
  template<typename CALLBACK>
  static void RegisterScalar(BuiltinFunctions& loader, const char* name,
                             CALLBACK&& callback);

  template<typename CALLBACK>
  static void RegisterAggregate(BuiltinFunctions& loader, const char* name,
                                CALLBACK&& callback);

  static void RegisterMacro(BuiltinFunctions& loader, const BuiltinMacro& macro,
                            const char* description, const char* example = "");

  static void RegisterTable(BuiltinFunctions& loader,
                            TableFunctionSet functions, const char* description,
                            const char* example = "");

  static std::string RemoveIndentAndTrailingWhitespace(const char* str);

 private:
  static void Register(BuiltinFunctions& loader,
                       ScalarFunctionBuilder& builder);
  static void Register(BuiltinFunctions& loader,
                       AggregateFunctionBuilder& builder);
};

//------------------------------------------------------------------------------
// Scalar Function Variant Builder
//------------------------------------------------------------------------------

class ScalarFunctionVariantBuilder {
  friend class ScalarFunctionBuilder;

 public:
  void AddParameter(const char* name, const LogicalType& type);
  void SetReturnType(LogicalType type);
  void SetFunction(scalar_function_t fn);
  void SetInit(init_local_state_t init);
  void SetBind(bind_scalar_function_t bind);
  void SetSerialize(function_serialize_t serialize);
  void SetDeserialize(function_deserialize_t deserialize);
  void SetFilterPrune(propagate_filter_t filter_prune);
  void SetDescription(const std::string& desc);
  void SetExample(const std::string& ex);
  void CanThrowErrors();

 private:
  explicit ScalarFunctionVariantBuilder()
    : function({}, LogicalTypeId::INVALID, nullptr) {}

  ScalarFunction function;
  sdb::catalog::FunctionDescription description;
};

inline void ScalarFunctionVariantBuilder::AddParameter(
  const char* name, const LogicalType& type) {
  function.GetSignature().AddParameter(Identifier(name), type);
  description.parameter_types.emplace_back(type);
}

inline void ScalarFunctionVariantBuilder::SetReturnType(LogicalType type) {
  function.SetReturnType(std::move(type));
}

inline void ScalarFunctionVariantBuilder::SetFunction(scalar_function_t fn) {
  function.SetFunctionCallback(std::move(fn));
}

inline void ScalarFunctionVariantBuilder::SetInit(init_local_state_t init) {
  function.SetInitStateCallback(init);
}

inline void ScalarFunctionVariantBuilder::SetBind(bind_scalar_function_t bind) {
  function.SetBindCallback(bind);
}
inline void ScalarFunctionVariantBuilder::SetSerialize(
  function_serialize_t serialize) {
  function.SetSerializeCallback(serialize);
}
inline void ScalarFunctionVariantBuilder::SetDeserialize(
  function_deserialize_t deserialize) {
  function.SetDeserializeCallback(deserialize);
}

inline void ScalarFunctionVariantBuilder::SetFilterPrune(
  propagate_filter_t filter_prune) {
  function.SetFilterPruneCallback(filter_prune);
}

inline void ScalarFunctionVariantBuilder::SetDescription(
  const std::string& desc) {
  description.description = desc;
}

inline void ScalarFunctionVariantBuilder::SetExample(const std::string& ex) {
  description.examples.emplace_back(ex);
}

inline void ScalarFunctionVariantBuilder::CanThrowErrors() {
  function.SetFallible();
}

//------------------------------------------------------------------------------
// Scalar Function Builder
//------------------------------------------------------------------------------

class ScalarFunctionBuilder {
  friend class FunctionBuilder;

 public:
  template<typename CALLBACK>
  void AddVariant(CALLBACK&& callback);
  void SetCategory(std::string value) { category = std::move(value); }
  void SetDescription(const std::string& desc);
  void SetExample(const std::string& ex);

 private:
  explicit ScalarFunctionBuilder(const char* name) : set(name) {}

  ScalarFunctionSet set;
  std::vector<sdb::catalog::FunctionDescription> descriptions;
  std::string category;

  // If not set by a variant
  std::string default_description;
  std::string default_example;
};

inline void ScalarFunctionBuilder::SetDescription(const std::string& desc) {
  default_description =
    FunctionBuilder::RemoveIndentAndTrailingWhitespace(desc.c_str());
}

inline void ScalarFunctionBuilder::SetExample(const std::string& ex) {
  default_example =
    FunctionBuilder::RemoveIndentAndTrailingWhitespace(ex.c_str());
}

template<typename CALLBACK>
void ScalarFunctionBuilder::AddVariant(CALLBACK&& callback) {
  ScalarFunctionVariantBuilder builder;

  callback(builder);

  // A return type is required
  if (builder.function.GetReturnType().id() == LogicalTypeId::INVALID) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Return type not set in ScalarFunctionBuilder::AddVariant"));
  }

  // Add the new variant to the set
  set.AddFunction(std::move(builder.function));

  // Add the description
  descriptions.emplace_back(std::move(builder.description));
}

//------------------------------------------------------------------------------
// Aggregate
//------------------------------------------------------------------------------

class AggregateFunctionBuilder {
  friend class FunctionBuilder;

 public:
  void SetCategory(std::string value) { category = std::move(value); }
  void SetDescription(const std::string& desc);
  void SetExample(const std::string& ex);
  void SetFunction(const AggregateFunction& function);
  void CanThrowErrors();

 private:
  explicit AggregateFunctionBuilder(const char* name) : set(name) {}
  std::string description;
  std::string example;
  std::string category;
  AggregateFunctionSet set;
};

inline void AggregateFunctionBuilder::SetFunction(
  const AggregateFunction& function) {
  set.AddFunction(function);
}

inline void AggregateFunctionBuilder::SetDescription(const std::string& desc) {
  description = desc;
}
inline void AggregateFunctionBuilder::SetExample(const std::string& ex) {
  example = ex;
}

inline void AggregateFunctionBuilder::CanThrowErrors() {
  set.ApplyToFunctions(
    [](AggregateFunction& function) { function.SetFallible(); });
}

//------------------------------------------------------------------------------
// Function Builder Methods
//------------------------------------------------------------------------------

template<typename CALLBACK>
void FunctionBuilder::RegisterScalar(BuiltinFunctions& loader, const char* name,
                                     CALLBACK&& callback) {
  ScalarFunctionBuilder builder(name);
  callback(builder);
  Register(loader, builder);
}

template<typename CALLBACK>
void FunctionBuilder::RegisterAggregate(BuiltinFunctions& loader,
                                        const char* name, CALLBACK&& callback) {
  AggregateFunctionBuilder builder(name);
  callback(builder);
  Register(loader, builder);
}

}  // namespace duckdb
