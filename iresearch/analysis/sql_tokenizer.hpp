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

#include <absl/synchronization/mutex.h>

#include <array>
#include <cstdint>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/types/vector_cache.hpp>
#include <iresearch/common/vector_size.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/serializer.hpp"
#include "tokenizer.hpp"

namespace duckdb {

class Expression;

}

namespace irs::analysis {

struct TokenizerOptions;

struct BoundSqlExpression {
  explicit BoundSqlExpression(
    std::string bytes,
    std::shared_ptr<const duckdb::Expression> expression = nullptr)
    : bytes{std::move(bytes)}, expression{std::move(expression)} {}

  std::string bytes;
  std::shared_ptr<const duckdb::Expression> expression ABSL_GUARDED_BY(mutex);
  absl::Mutex mutex;
};

template<typename Context>
void SerdeWrite(Context ctx, const std::shared_ptr<BoundSqlExpression>& bound) {
  utils::detail::WriteString(ctx.io(), bound->bytes);
}

template<typename Context>
void SerdeRead(Context ctx, std::shared_ptr<BoundSqlExpression>& bound) {
  bound = std::make_shared<BoundSqlExpression>(ctx.io().ReadString());
}

struct BoundSql {
  std::shared_ptr<BoundSqlExpression> expression;
  duckdb::LogicalType type;
};

struct SqlCall {
  static constexpr uint32_t kBatch = STANDARD_VECTOR_SIZE;

  static inline constinit std::unique_ptr<SqlCall> (*bind)(
    duckdb::ClientContext& ctx, BoundSqlExpression& expression,
    std::string_view owner, const duckdb::LogicalType& input) = nullptr;

  SqlCall(duckdb::Allocator& allocator, const duckdb::LogicalType& type)
    : result_cache{allocator, type}, result{result_cache} {}
  virtual ~SqlCall() = default;

  virtual void Run(uint32_t count) = 0;

  size_t MemoryUsage() const noexcept {
    return sizeof(SqlCall) + result.GetAllocationSize();
  }

  std::array<duckdb::string_t, kBatch> values;
  std::array<uint32_t, kBatch> rows;
  duckdb::VectorCache result_cache;
  duckdb::Vector result;
};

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

  TypeInfo::type_id type() const noexcept final {
    return irs::Type<SqlTokenizer>::id();
  }

  void Bind(duckdb::ClientContext& ctx) final;
  void Unbind() noexcept final { _call.reset(); }

  size_t MemoryUsage() const noexcept final {
    return _call ? _call->MemoryUsage() : 0;
  }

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

  void Bind(duckdb::ClientContext& ctx);
  void Unbind() noexcept { _call.reset(); }

  bool Test(const duckdb::string_t& value);
  bool Apply(const duckdb::string_t* terms, uint32_t count, uint64_t* valid);

  size_t MemoryUsage() const noexcept {
    return _call ? _call->MemoryUsage() : 0;
  }

 private:
  std::string_view _owner;
  std::shared_ptr<BoundSqlExpression> _expression;
  std::unique_ptr<SqlCall> _call;
  duckdb::LogicalType _input;
};

}  // namespace irs::analysis
