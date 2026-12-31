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
#include <exception>
#include <functional>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/arg_properties.hpp"
#include "server/function/function.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

class BaseStatistics;
class Binder;
class BoundFunctionExpression;
class BoundScalarFunction;
class Deserializer;
class Serializer;

struct ScalarFunctionInfo : Castable {
  virtual ~ScalarFunctionInfo() = default;
};

struct BindLambdaContext : Castable {
  virtual ~BindLambdaContext() = default;
};

struct FunctionStatisticsPruneInput {
  const BaseStatistics* ChildStats(idx_t index) const noexcept {
    return index < child_stats.size() ? child_stats[index].get() : nullptr;
  }

  const BoundFunctionExpression& function;
  optional_ptr<FunctionData> bind_data;
  const std::vector<optional_ptr<const BaseStatistics>>& child_stats;
};

struct FunctionStatisticsInput {
  FunctionStatisticsInput(BoundFunctionExpression& expr,
                          optional_ptr<FunctionData> bind_data,
                          std::vector<BaseStatistics>& child_stats,
                          std::unique_ptr<Expression>* expr_ptr);

  BoundFunctionExpression& expr;
  optional_ptr<FunctionData> bind_data;
  std::vector<BaseStatistics>& child_stats;
  std::unique_ptr<Expression>* expr_ptr;
  bool statistics_hidden = false;
};

struct FunctionBindExpressionInput {
  ClientContext& context;
  BoundScalarFunction& bound_function;
  optional_ptr<FunctionData> bind_data;
  std::vector<std::unique_ptr<Expression>>& children;
  optional_ptr<Binder> binder;
};

struct FunctionUnbindInput {
  const BoundFunctionExpression& expression;
  std::vector<std::unique_ptr<ParsedExpression>> children;
};

struct FunctionToStringInput {
  const Expression& GetChild(idx_t index) const { return *children[index]; }

  const BoundScalarFunction& bound_function;
  optional_ptr<FunctionData> bind_data;
  std::span<const std::unique_ptr<Expression>> children;
};

class BindScalarFunctionInput;

using scalar_function_t =
  std::function<void(DataChunk&, ExpressionState&, Vector&)>;
using bind_scalar_function_t =
  std::unique_ptr<FunctionData> (*)(BindScalarFunctionInput& input);
using init_local_state_t = std::unique_ptr<FunctionLocalState> (*)(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data);
using scalar_function_select_t =
  idx_t (*)(DataChunk& args, ExpressionState& state,
            optional_ptr<const SelectionVector> sel,
            optional_ptr<SelectionVector> true_sel,
            optional_ptr<SelectionVector> false_sel);
using function_statistics_t = std::unique_ptr<BaseStatistics> (*)(
  ClientContext& context, FunctionStatisticsInput& input);
using bind_lambda_function_t = LogicalType (*)(
  ClientContext& context, std::span<const LogicalType> child_types,
  idx_t parameter_idx, optional_ptr<BindLambdaContext> bind_lambda_context);
using function_serialize_t =
  void (*)(Serializer& serializer, const optional_ptr<FunctionData> bind_data,
           const BoundScalarFunction& function);
using function_deserialize_t = std::unique_ptr<FunctionData> (*)(
  Deserializer& deserializer, BoundScalarFunction& function);
using propagate_filter_t =
  FilterPropagateResult (*)(const FunctionStatisticsPruneInput& input);
using function_bind_expression_t =
  std::unique_ptr<Expression> (*)(FunctionBindExpressionInput& input);
using function_to_string_t = std::string (*)(FunctionToStringInput& input);
using scalar_function_unbind_t =
  std::unique_ptr<ParsedExpression> (*)(FunctionUnbindInput& input);
using function_get_expression_type_t =
  ExpressionType (*)(FunctionToStringInput& input);

struct BucketGrid {
  enum class Family : uint8_t {
    NONE,
    NAIVE,
    ZONED,
  };

  bool Nests(const BucketGrid& finer) const noexcept {
    return finer.width > 0 && width % finer.width == 0 &&
           (anchor - finer.anchor) % finer.width == 0;
  }

  Family family = Family::NONE;
  uint8_t variant = 0;
  bool origin_days = false;
  bool fixed_offset = false;
  int64_t width = 0;
  int64_t anchor = 0;
  LogicalType input_type;
  std::string identity;
};

class BucketRewrite {
 public:
  virtual ~BucketRewrite() = default;

  virtual idx_t InputIndex() const = 0;
  virtual optional_ptr<Expression> CustomInput() const { return nullptr; }
  virtual bool TryConstantRange(int64_t& min_bucket,
                                int64_t& max_bucket) const {
    return false;
  }
  virtual bool TryBucketRange(const BaseStatistics& input_stats,
                              int64_t& min_bucket, int64_t& max_bucket) = 0;
  virtual std::unique_ptr<Expression> Bucket(
    std::unique_ptr<Expression> input) const = 0;
  virtual std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const = 0;

  virtual int64_t GranularityMicros() const { return 0; }
  virtual std::unique_ptr<Expression> UnbucketCore(
    std::unique_ptr<Expression> bucket) const {
    return Unbucket(std::move(bucket));
  }
  virtual BucketGrid Grid() const { return {}; }
  virtual bool Contains(const BucketGrid& finer) const { return false; }
  virtual std::unique_ptr<BucketRewrite> TryTimeOfDay(ClientContext& context,
                                                      Expression& input) const {
    return nullptr;
  }
  virtual std::unique_ptr<BucketRewrite> TryLocalTime() const {
    return nullptr;
  }
};

using bucket_rewrite_t = std::unique_ptr<BucketRewrite> (*)(
  ClientContext& context, const BoundFunctionExpression& expr);
using execution_rewrite_t =
  std::unique_ptr<Expression> (*)(BoundFunctionExpression& expr);

struct ScalarFunctionCallbacks {
  bool operator==(const ScalarFunctionCallbacks& other) const noexcept;

  scalar_function_t function;
  scalar_function_select_t select_function = nullptr;
  bind_scalar_function_t bind = nullptr;
  init_local_state_t init_local_state = nullptr;
  function_statistics_t statistics = nullptr;
  bind_lambda_function_t bind_lambda = nullptr;
  function_bind_expression_t bind_expression = nullptr;
  function_to_string_t to_string = nullptr;
  scalar_function_unbind_t unbind = nullptr;
  function_get_expression_type_t get_expression_type = nullptr;
  function_serialize_t serialize = nullptr;
  function_deserialize_t deserialize = nullptr;
  propagate_filter_t filter_prune = nullptr;
  bucket_rewrite_t bucket_rewrite = nullptr;
  execution_rewrite_t execution_rewrite = nullptr;
};

#ifdef SDB_DEV
[[noreturn]] IRS_NO_INLINE void ThrowNonFallibleFunctionError(
  const Identifier& name, const irs::DataException& error);
#endif

class BaseScalarFunction : public WithProperties<FunctionProperties>,
                           public WithFunctionInfo<ScalarFunctionInfo> {
 public:
  template<typename Self>
  auto& GetCallbacks(this Self& self) noexcept {
    return self.callbacks;
  }

  bool RequiresOrderedExecution() const noexcept {
    return properties.requires_ordered_execution;
  }
  void SetRequiresOrderedExecution(bool value) noexcept {
    properties.requires_ordered_execution = value;
  }
  bool IsParallelUnsafe() const noexcept { return properties.parallel_unsafe; }
  void SetParallelUnsafe(bool value) noexcept {
    properties.parallel_unsafe = value;
  }
  bool GetLazyArguments() const noexcept { return properties.lazy_arguments; }
  void SetLazyArguments(bool value) noexcept {
    properties.lazy_arguments = value;
  }
  bool IsPlannerOnly() const noexcept { return properties.planner_only; }
  void SetPlannerOnly(bool value) noexcept { properties.planner_only = value; }
  void SetCaptureArgumentAliases(bool value) noexcept {
    properties.capture_argument_aliases = value;
  }

  bool HasFunctionCallback() const noexcept {
    return static_cast<bool>(callbacks.function);
  }
  const scalar_function_t& GetFunctionCallback() const noexcept {
    return callbacks.function;
  }
  void SetFunctionCallback(scalar_function_t callback) {
    callbacks.function = std::move(callback);
  }

  bool HasSelectCallback() const noexcept { return callbacks.select_function; }
  void SetSelectCallback(scalar_function_select_t callback) noexcept {
    callbacks.select_function = callback;
  }

  bool HasBindCallback() const noexcept { return callbacks.bind; }
  bind_scalar_function_t GetBindCallback() const noexcept {
    return callbacks.bind;
  }
  void SetBindCallback(bind_scalar_function_t callback) noexcept {
    callbacks.bind = callback;
  }

  bool HasBindLambdaCallback() const noexcept { return callbacks.bind_lambda; }
  bind_lambda_function_t GetBindLambdaCallback() const noexcept {
    return callbacks.bind_lambda;
  }
  void SetBindLambdaCallback(bind_lambda_function_t callback) noexcept {
    callbacks.bind_lambda = callback;
  }

  bool HasBindExpressionCallback() const noexcept {
    return callbacks.bind_expression;
  }
  function_bind_expression_t GetBindExpressionCallback() const noexcept {
    return callbacks.bind_expression;
  }
  void SetBindExpressionCallback(function_bind_expression_t callback) noexcept {
    callbacks.bind_expression = callback;
  }

  bool HasInitStateCallback() const noexcept {
    return callbacks.init_local_state;
  }
  init_local_state_t GetInitStateCallback() const noexcept {
    return callbacks.init_local_state;
  }
  void SetInitStateCallback(init_local_state_t callback) noexcept {
    callbacks.init_local_state = callback;
  }

  bool HasStatisticsCallback() const noexcept { return callbacks.statistics; }
  function_statistics_t GetStatisticsCallback() const noexcept {
    return callbacks.statistics;
  }
  void SetStatisticsCallback(function_statistics_t callback) noexcept {
    callbacks.statistics = callback;
  }

  function_serialize_t GetSerializeCallback() const noexcept {
    return callbacks.serialize;
  }
  void SetSerializeCallback(function_serialize_t callback) noexcept {
    callbacks.serialize = callback;
  }
  function_deserialize_t GetDeserializeCallback() const noexcept {
    return callbacks.deserialize;
  }
  void SetDeserializeCallback(function_deserialize_t callback) noexcept {
    callbacks.deserialize = callback;
  }

  bool HasFilterPruneCallback() const noexcept {
    return callbacks.filter_prune;
  }
  propagate_filter_t GetFilterPruneCallback() const noexcept {
    return callbacks.filter_prune;
  }
  void SetFilterPruneCallback(propagate_filter_t callback) noexcept {
    callbacks.filter_prune = callback;
  }

  bool HasBucketRewriteCallback() const noexcept {
    return callbacks.bucket_rewrite;
  }
  bucket_rewrite_t GetBucketRewriteCallback() const noexcept {
    return callbacks.bucket_rewrite;
  }
  void SetBucketRewriteCallback(bucket_rewrite_t callback) noexcept {
    callbacks.bucket_rewrite = callback;
  }

  execution_rewrite_t GetExecutionRewriteCallback() const noexcept {
    return callbacks.execution_rewrite;
  }
  void SetExecutionRewriteCallback(execution_rewrite_t callback) noexcept {
    callbacks.execution_rewrite = callback;
  }

  bool HasToStringCallback() const noexcept { return callbacks.to_string; }
  void SetToStringCallback(function_to_string_t callback) noexcept {
    callbacks.to_string = callback;
  }
  std::string FunctionToString(FunctionToStringInput& input) const {
    return callbacks.to_string(input);
  }

  bool HasUnbindCallback() const noexcept { return callbacks.unbind; }
  scalar_function_unbind_t GetUnbindCallback() const noexcept {
    return callbacks.unbind;
  }
  void SetUnbindCallback(scalar_function_unbind_t callback) noexcept {
    callbacks.unbind = callback;
  }

  void SetGetExpressionTypeCallback(
    function_get_expression_type_t callback) noexcept {
    callbacks.get_expression_type = callback;
  }
  ExpressionType GetExpressionType(FunctionToStringInput& input) const {
    return callbacks.get_expression_type ? callbacks.get_expression_type(input)
                                         : ExpressionType::BOUND_FUNCTION;
  }

  void Execute(this const auto& self, DataChunk& args, ExpressionState& state,
               Vector& result) {
    self.Guarded([&] { self.callbacks.function(args, state, result); });
  }
  idx_t Select(this const auto& self, DataChunk& args, ExpressionState& state,
               const SelectionVector* sel, SelectionVector* true_sel,
               SelectionVector* false_sel) {
    return self.Guarded([&] {
      return self.callbacks.select_function(args, state, sel, true_sel,
                                            false_sel);
    });
  }

 protected:
  using WithFunctionInfo::WithFunctionInfo;

  BaseScalarFunction() = default;

  auto Guarded(this const auto& self, auto&& run) {
#ifdef SDB_DEV
    if (self.properties.errors == FunctionErrors::CANNOT_ERROR) {
      try {
        return run();
      } catch (const irs::DataException& error) {
        ThrowNonFallibleFunctionError(self.GetName(), error);
      }
    }
#endif
    return run();
  }

  ScalarFunctionCallbacks callbacks;
};

class ScalarFunction : public BaseScalarFunction, public SimpleFunction {
 public:
  ScalarFunction(Identifier name, FunctionSignature signature,
                 scalar_function_t function);
  ScalarFunction(Identifier name, std::vector<LogicalType> arguments,
                 LogicalType return_type, scalar_function_t function,
                 bind_scalar_function_t bind = nullptr,
                 function_statistics_t statistics = nullptr,
                 init_local_state_t init_local_state = nullptr,
                 LogicalType varargs = LogicalTypeId::INVALID,
                 FunctionStability stability = FunctionStability::CONSISTENT,
                 FunctionNullHandling null_handling =
                   FunctionNullHandling::DEFAULT_NULL_HANDLING,
                 bind_lambda_function_t bind_lambda = nullptr);
  ScalarFunction(std::vector<LogicalType> arguments, LogicalType return_type,
                 scalar_function_t function,
                 bind_scalar_function_t bind = nullptr,
                 function_statistics_t statistics = nullptr,
                 init_local_state_t init_local_state = nullptr,
                 LogicalType varargs = LogicalTypeId::INVALID,
                 FunctionStability stability = FunctionStability::CONSISTENT,
                 FunctionNullHandling null_handling =
                   FunctionNullHandling::DEFAULT_NULL_HANDLING,
                 bind_lambda_function_t bind_lambda = nullptr)
    : ScalarFunction{Identifier{},
                     std::move(arguments),
                     std::move(return_type),
                     std::move(function),
                     bind,
                     statistics,
                     init_local_state,
                     std::move(varargs),
                     stability,
                     null_handling,
                     bind_lambda} {}
  ScalarFunction(Identifier name,
                 std::initializer_list<FunctionParameter> parameters,
                 LogicalType return_type, scalar_function_t function,
                 bind_scalar_function_t bind = nullptr,
                 function_statistics_t statistics = nullptr,
                 init_local_state_t init_local_state = nullptr,
                 LogicalType varargs = LogicalTypeId::INVALID,
                 FunctionStability stability = FunctionStability::CONSISTENT,
                 FunctionNullHandling null_handling =
                   FunctionNullHandling::DEFAULT_NULL_HANDLING,
                 bind_lambda_function_t bind_lambda = nullptr);
  ScalarFunction(std::initializer_list<FunctionParameter> parameters,
                 LogicalType return_type, scalar_function_t function,
                 bind_scalar_function_t bind = nullptr,
                 function_statistics_t statistics = nullptr,
                 init_local_state_t init_local_state = nullptr,
                 LogicalType varargs = LogicalTypeId::INVALID,
                 FunctionStability stability = FunctionStability::CONSISTENT,
                 FunctionNullHandling null_handling =
                   FunctionNullHandling::DEFAULT_NULL_HANDLING,
                 bind_lambda_function_t bind_lambda = nullptr)
    : ScalarFunction{Identifier{},
                     parameters,
                     std::move(return_type),
                     std::move(function),
                     bind,
                     statistics,
                     init_local_state,
                     std::move(varargs),
                     stability,
                     null_handling,
                     bind_lambda} {}

  std::unique_ptr<BoundFunctionExpression> Bind(
    ClientContext& context, std::vector<std::unique_ptr<Expression>> arguments,
    optional_ptr<Binder> binder = nullptr) const;

  std::span<const ArgProperties> GetAllArgProperties() const noexcept {
    return _arg_properties;
  }
  ScalarFunction& SetArgProperties(idx_t argument, ArgProperties properties) {
    if (_arg_properties.size() <= argument) {
      _arg_properties.resize(argument + 1);
    }
    _arg_properties[argument] = properties;
    return *this;
  }
  ScalarFunction& SetArgProperties(std::vector<ArgProperties> properties) {
    _arg_properties = std::move(properties);
    return *this;
  }
  ScalarFunction& SetUnaryArgProperties(ArgProperties properties) {
    return SetArgProperties(0, properties);
  }

  static void NopFunction(DataChunk& input, ExpressionState& state,
                          Vector& result);

  template<typename A, typename R, typename Op>
  static void UnaryFunction(DataChunk& input, ExpressionState&,
                            Vector& result) {
    SDB_ASSERT(input.ColumnCount() >= 1);
    UnaryExecutor::Execute<A, R, Op>(input.data[0], result);
  }
  template<typename A, typename B, typename R, typename Op>
  static void BinaryFunction(DataChunk& input, ExpressionState&,
                             Vector& result) {
    SDB_ASSERT(input.ColumnCount() == 2);
    BinaryExecutor::ExecuteStandard<A, B, R, Op>(input.data[0], input.data[1],
                                                 result);
  }

  template<typename Op>
  static scalar_function_t GetScalarUnaryFunction(const LogicalType& type) {
    return irs::Resolve<NumericTypes>(type.InternalType(), []<typename T> {
      return scalar_function_t{UnaryFunction<T, T, Op>};
    });
  }
  template<typename R, typename Op>
  static scalar_function_t GetScalarUnaryFunctionFixedReturn(
    const LogicalType& type) {
    return irs::Resolve<NumericTypes>(type.InternalType(), []<typename T> {
      return scalar_function_t{UnaryFunction<T, R, Op>};
    });
  }

 private:
  std::vector<ArgProperties> _arg_properties;
};

class BoundScalarFunction : public BaseScalarFunction,
                            public BoundSimpleFunction {
 public:
  explicit BoundScalarFunction(const ScalarFunction& function);
  explicit BoundScalarFunction(std::shared_ptr<const ScalarFunction> function);

  bool operator==(const BoundScalarFunction& other) const;
  template<typename H>
  friend H AbslHashValue(H state, const BoundScalarFunction& function) {
    return H::combine(std::move(state),
                      static_cast<const BoundSimpleFunction&>(function),
                      function.GetName());
  }

  const std::shared_ptr<const ScalarFunction>& GetDefinition() const noexcept {
    return _definition;
  }
  void SetDefinition(std::shared_ptr<const ScalarFunction> definition);

  bool HasArgProperties() const noexcept { return !_arg_properties.empty(); }
  ArgProperties GetArgProperties(idx_t argument) const noexcept {
    return argument < _arg_properties.size() ? _arg_properties[argument]
                                             : ArgProperties{};
  }
  void DropArgProperties() noexcept { _arg_properties = {}; }

 private:
  std::shared_ptr<const ScalarFunction> _definition;
  std::span<const ArgProperties> _arg_properties;
};

class BindScalarFunctionInput : public BindFunctionInput {
 public:
  BindScalarFunctionInput(ClientContext& context,
                          BoundScalarFunction& bound_function,
                          std::vector<std::unique_ptr<Expression>>& arguments,
                          optional_ptr<Binder> binder = nullptr)
    : BindFunctionInput{context, bound_function, arguments,
                        &bound_function.GetDefinition()->GetSignature()},
      _bound_function{bound_function},
      _binder{binder.get()} {}

  BoundScalarFunction& GetBoundFunction() const noexcept {
    return _bound_function;
  }
  bool HasBinder() const noexcept { return _binder; }
  Binder& GetBinder() const;

  LogicalType GetNamedType(std::string_view name) const;
  const sdb::catalog::RoleAccess& Role() const;

 private:
  BoundScalarFunction& _bound_function;
  Binder* _binder;
};

}  // namespace duckdb
