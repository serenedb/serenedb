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

#include <iresearch/planner/expression.hpp>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/utils/serializer.hpp"
#include "iresearch/utils/tracked.hpp"
#include "tokenizer.hpp"

namespace irs::analysis {

struct SqlCall;
struct TokenizerOptions;

inline constexpr std::string_view kInputColumn = "input";

class BoundSqlExpression final : private util::Noncopyable {
 public:
  BoundSqlExpression(TrackedAllocator<> alloc, std::string_view bytes,
                     duckdb::unique_ptr<duckdb::Expression> expr = nullptr);
  ~BoundSqlExpression();

  std::string_view Bytes() const noexcept { return _bytes; }

  const duckdb::Expression& Get(duckdb::ClientContext& ctx,
                                std::string_view owner);

 private:
  TrackedString _bytes;
  absl::Mutex _mutex;
  duckdb::unique_ptr<duckdb::Expression> _expr ABSL_GUARDED_BY(_mutex);
};

template<typename Context>
void SerdeWrite(Context ctx, const std::shared_ptr<BoundSqlExpression>& bound) {
  utils::detail::WriteString(ctx.io(), bound->Bytes());
}

template<typename Context>
void SerdeRead(Context ctx, std::shared_ptr<BoundSqlExpression>& bound) {
  bound = MakeTrackedShared<BoundSqlExpression>(
    GlobalAccount(), GlobalAccount(), ctx.io().ReadString());
}

struct BoundSql {
  std::shared_ptr<BoundSqlExpression> expression;
  duckdb::LogicalType type;
};

BoundSql BindSql(BindContext& ctx, std::string_view owner,
                 std::string_view text, const duckdb::LogicalType& input,
                 absl::FunctionRef<duckdb::unique_ptr<duckdb::Expression>(
                   duckdb::unique_ptr<duckdb::Expression>)>
                   shape);

class SqlTokenizer final : public Tokenizer, private util::Noncopyable {
 public:
  struct Options {
    using Owner = SqlTokenizer;
    TrackedString expression{TrackedAllocator<char>{GlobalAccount()}};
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

  SqlTokenizer(TrackedAllocator<> alloc, const Options& options,
               const MakeContext& ctx);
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
  TrackedUniquePtr<SqlCall> _call;
  duckdb::LogicalType _input;
};

class SqlPredicate final : private util::Noncopyable {
 public:
  SqlPredicate(std::string_view owner,
               std::shared_ptr<BoundSqlExpression> expression,
               duckdb::LogicalTypeId input, TrackedAllocator<> alloc);
  ~SqlPredicate();

  void Bind(duckdb::ClientContext& ctx);
  void Unbind() noexcept;

  bool Test(const duckdb::string_t& value);
  bool Apply(const duckdb::string_t* terms, uint32_t count, uint64_t* valid);

  size_t MemoryUsage() const noexcept;

 private:
  std::string_view _owner;
  std::shared_ptr<BoundSqlExpression> _expression;
  TrackedUniquePtr<SqlCall> _call;
  duckdb::LogicalType _input;
  TrackedAllocator<> _alloc;
};

}  // namespace irs::analysis
