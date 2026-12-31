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
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <string_view>

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/catalog/tokenizer/bind_context.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/serialized_expression.hpp"

namespace irs::analysis {

struct SqlCall;
struct TokenizerOptions;

inline constexpr std::string_view kInputColumn = "input";

class BoundSqlExpression final : private util::Noncopyable {
 public:
  explicit BoundSqlExpression(duckdb::SerializedExpression stored);
  ~BoundSqlExpression();

  const duckdb::SerializedExpression& Stored() const noexcept {
    return _stored;
  }

  const duckdb::Expression& Get(std::string_view owner);

 private:
  duckdb::SerializedExpression _stored;
  absl::Mutex _mutex;
  std::unique_ptr<duckdb::ClientContext> _session ABSL_GUARDED_BY(_mutex);
  std::unique_ptr<duckdb::Expression> _expr ABSL_GUARDED_BY(_mutex);
};

template<typename Context>
void SerdeWrite(Context ctx, const std::shared_ptr<BoundSqlExpression>& bound) {
  utils::WriteTuple(ctx.io(), bound->Stored());
}

template<typename Context>
void SerdeRead(Context ctx, std::shared_ptr<BoundSqlExpression>& bound) {
  duckdb::SerializedExpression stored;
  utils::ReadTuple(ctx.io(), stored);
  bound = std::make_shared<BoundSqlExpression>(std::move(stored));
}

struct BoundSql {
  std::shared_ptr<BoundSqlExpression> expression;
  duckdb::LogicalType type;
};

BoundSql BindSql(BindContext& ctx, std::string_view owner,
                 std::string_view text, const duckdb::LogicalType& input,
                 absl::FunctionRef<std::unique_ptr<duckdb::Expression>(
                   std::unique_ptr<duckdb::Expression>)>
                   shape);

class SqlTokenizer final : public Tokenizer, private util::Noncopyable {
 public:
  struct Options {
    using Owner = SqlTokenizer;
    std::string expression;
    bool list = false;
    std::shared_ptr<BoundSqlExpression> bound;
  };

  static constexpr std::string_view type_name() noexcept { return "sql"; }

  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);
  static TokenTraits ResolveTraits(const Options& options) noexcept {
    return {.unique = !options.list};
  }
  static ptr Make(const Options& options, const MakeContext& ctx);

  SqlTokenizer(const Options& options, const MakeContext& ctx);
  ~SqlTokenizer() override;

  TypeInfo::type_id type() const noexcept final {
    return irs::Type<SqlTokenizer>::id();
  }

  void Bind(duckdb::ClientContext& ctx) final;
  void Unbind() noexcept final;

  size_t MemoryUsage() const noexcept final;

  using Tokenizer::Fill;

  bool Fill(const duckdb::string_t& value, TokenSink& sink, FillCtx ctx) final;

  void Fill(const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
            doc_id_t first_doc, TokenSink& sink, FillCtx ctx) final;

 private:
  std::shared_ptr<BoundSqlExpression> _expression;
  std::unique_ptr<SqlCall> _call;
  duckdb::LogicalType _input;
};

class SqlPredicate final : private util::Noncopyable {
 public:
  SqlPredicate(std::string_view owner,
               std::shared_ptr<BoundSqlExpression> expression,
               duckdb::LogicalTypeId input);
  ~SqlPredicate();

  void Bind(duckdb::ClientContext& ctx);
  void Unbind() noexcept;

  bool Test(const duckdb::string_t& value);
  bool Apply(const duckdb::string_t* terms, uint32_t count, uint64_t* valid);

  size_t MemoryUsage() const noexcept;

 private:
  std::string_view _owner;
  std::shared_ptr<BoundSqlExpression> _expression;
  std::unique_ptr<SqlCall> _call;
  duckdb::LogicalType _input;
};

}  // namespace irs::analysis
