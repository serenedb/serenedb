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

#include <duckdb/planner/expression.hpp>
#include <duckdb/storage/shared_object_cache.hpp>
#include <memory>
#include <string>
#include <string_view>

#include "tokenizer.hpp"

namespace irs::analysis {

struct SqlCall;
struct BoundTokenizerOptions;

inline constexpr std::string_view kInputColumn = "input";

struct BoundSql {
  std::string bytes;
  duckdb::LogicalType type;
};

BoundSql BindSql(BindContext& ctx, std::string_view owner,
                 std::string_view text, const duckdb::LogicalType& input,
                 absl::FunctionRef<duckdb::unique_ptr<duckdb::Expression>(
                   duckdb::unique_ptr<duckdb::Expression>)>
                   shape);

class SqlExpression final : public duckdb::ObjectCacheEntry {
 public:
  static constexpr std::string_view ObjectType() {
    return "sdb_sql_expression";
  }

  static duckdb::shared_ptr<SqlExpression> Get(duckdb::SharedObjectCache& cache,
                                               std::string_view bound);

  explicit SqlExpression(std::string_view bound);
  ~SqlExpression() final;

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return 0u; }

  const duckdb::Expression& Deserialize(duckdb::ClientContext& ctx,
                                        std::string_view owner);

 private:
  absl::Mutex _mutex;
  std::string _bound ABSL_GUARDED_BY(_mutex);
  std::unique_ptr<duckdb::Expression> _expr ABSL_GUARDED_BY(_mutex);
};

class SqlTokenizer final : public Tokenizer, private util::Noncopyable {
 public:
  struct Options {
    using Owner = SqlTokenizer;
    std::string expression;
  };
  struct Bound {
    using Owner = SqlTokenizer;
    bool list = false;
    std::string bound;
  };

  static constexpr std::string_view type_name() noexcept { return "sql"; }

  static BoundTokenizerOptions Bind(Options def,
                                    const duckdb::LogicalType& input,
                                    BindContext& ctx);
  static TokenTraits TraitsFor(const Bound& bound) noexcept {
    return {.unique = !bound.list};
  }
  static ptr Make(const Bound& bound, const MakeContext& ctx);

  SqlTokenizer(const Bound& bound, const MakeContext& ctx);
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
  duckdb::shared_ptr<SqlExpression> _expression;
  std::unique_ptr<SqlCall> _call;
  duckdb::LogicalType _input;
};

class SqlPredicate final : private util::Noncopyable {
 public:
  SqlPredicate(std::string_view owner, std::string_view bound,
               duckdb::LogicalTypeId input, duckdb::SharedObjectCache& cache);
  ~SqlPredicate();

  void Bind(duckdb::ClientContext& ctx);
  void Unbind() noexcept;

  bool Test(const duckdb::string_t& value);
  bool Apply(const duckdb::string_t* terms, uint32_t count, uint64_t* valid);

  size_t MemoryUsage() const noexcept;

 private:
  std::string_view _owner;
  duckdb::shared_ptr<SqlExpression> _expression;
  std::unique_ptr<SqlCall> _call;
  duckdb::LogicalType _input;
};

}  // namespace irs::analysis
