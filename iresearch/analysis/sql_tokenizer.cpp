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

#include "sql_tokenizer.hpp"

#include <array>
#include <functional>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/vector_cache.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/column_definition.hpp>
#include <iresearch/parser/column_list.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression_binder/check_binder.hpp>
#include <memory>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/pg/error_mapping.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/static_strings.hpp"

namespace irs::analysis {
namespace {

constexpr uint32_t kBatch = STANDARD_VECTOR_SIZE;

void ValidateParsed(std::string_view owner, duckdb::ParsedExpression& expr) {
  switch (expr.GetExpressionClass()) {
    case duckdb::ExpressionClass::SUBQUERY:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(owner, ": subqueries are not allowed"));
    case duckdb::ExpressionClass::PARAMETER:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(owner, ": parameters are not allowed"));
    case duckdb::ExpressionClass::FUNCTION: {
      auto& func = expr.Cast<duckdb::FunctionExpression>();
      const auto& name = func.GetQualifiedName();
      if (!func.IsBuiltin() &&
          (!name.Catalog().empty() ||
           (!name.Schema().empty() &&
            name.Schema() != irs::StaticStrings::kPgCatalogSchema))) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG(owner, ": function \"", name.Name().GetIdentifierName(),
                  "\": only built-in functions are allowed"));
      }
      if (name.Name().GetIdentifierName().starts_with("ts_")) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG(
            owner, ": text-search function \"", name.Name().GetIdentifierName(),
            "\" is not allowed in a ", owner,
            " tokenizer expression (it would recurse into the tokenizer)"));
      }
      func.SetQualifiedName(duckdb::QualifiedName{name.Name()});
      func.BuiltinMutable() = true;
    } break;
    default:
      break;
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expr,
    [owner](duckdb::ParsedExpression& child) { ValidateParsed(owner, child); });
}

std::unique_ptr<duckdb::ParsedExpression> ParseInputExpression(
  std::string_view owner, std::string_view text) {
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> exprs;
  try {
    exprs = duckdb::Parser::GetBuiltinParser().ParseExpressionList(text);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
  if (exprs.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(owner, ": expected exactly one expression"));
  }
  ValidateParsed(owner, *exprs[0]);
  return std::move(exprs[0]);
}

void VerifyFunctionsExist(duckdb::ClientContext& ctx, std::string_view owner,
                          const duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
    const auto& name =
      expr.Cast<duckdb::FunctionExpression>().GetQualifiedName().Name();
    const auto exists = [&](duckdb::CatalogType type) {
      return duckdb::Catalog::GetBuiltinEntry(
               ctx, type, name, duckdb::OnEntryNotFound::RETURN_NULL) !=
             nullptr;
    };
    if (!exists(duckdb::CatalogType::SCALAR_FUNCTION_ENTRY) &&
        !exists(duckdb::CatalogType::MACRO_ENTRY) &&
        !exists(duckdb::CatalogType::AGGREGATE_FUNCTION_ENTRY)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG(owner, ": function \"", name.GetIdentifierName(),
                              "\": only built-in functions are allowed"));
    }
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::ParsedExpression& child) {
      VerifyFunctionsExist(ctx, owner, child);
    });
}

std::unique_ptr<duckdb::Expression> BindInputExpression(
  BindContext& bind_ctx, std::string_view owner,
  const duckdb::ParsedExpression& parsed, const duckdb::LogicalType& input) {
  auto& ctx = bind_ctx.client;
  VerifyFunctionsExist(ctx, owner, parsed);
  auto expr = parsed.Copy();
  auto binder = bind_ctx.schema
                  ? duckdb::Binder::CreateTableBinder(ctx, *bind_ctx.schema)
                  : duckdb::Binder::CreateBinder(ctx);
  duckdb::ColumnList columns;
  columns.AddColumn(
    duckdb::ColumnDefinition{duckdb::Identifier{kInputColumn}, input});
  duckdb::physical_index_set_t bound_columns;
  duckdb::CheckBinder check_binder{*binder, ctx, duckdb::Identifier{owner},
                                   columns, bound_columns};
  check_binder.target_type =
    duckdb::LogicalType{duckdb::LogicalTypeId::INVALID};
  std::unique_ptr<duckdb::Expression> bound;
  try {
    bound = check_binder.Bind(expr);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
  if (!bound->IsConsistent() ||
      binder->GetStatementProperties().always_require_rebind) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
      ERR_MSG(owner, ": functions in the expression must be immutable"));
  }
  return bound;
}

template<typename Fn>
void RunInTransaction(duckdb::ClientContext& ctx, Fn&& fn) {
  if (ctx.transaction.HasActiveTransaction()) {
    fn();
  } else {
    ctx.RunFunctionInTransaction(fn);
  }
}

std::unique_ptr<duckdb::Expression> AsTokens(
  duckdb::ClientContext& ctx, std::unique_ptr<duckdb::Expression> bound) {
  const auto& type = bound->GetReturnType();
  const auto id = type.id();
  const bool list =
    id == duckdb::LogicalTypeId::LIST || id == duckdb::LogicalTypeId::ARRAY;
  const auto term = ResolveTokenType(type);
  if (id != duckdb::LogicalTypeId::ARRAY &&
      ElementType(type).id() == term.id()) {
    return bound;
  }
  return duckdb::BoundCastExpression::AddCastToType(
    ctx, std::move(bound), list ? duckdb::LogicalType::LIST(term) : term);
}

bool IsNestedCall(const duckdb::Expression& expr) {
  const auto expression_class = expr.GetExpressionClass();
  return expression_class != duckdb::ExpressionClass::BOUND_REF &&
         expression_class != duckdb::ExpressionClass::BOUND_CONSTANT;
}

bool IsDirectCall(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  const auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
  if (!call.Function().HasFunctionCallback()) {
    return false;
  }
  const bool propagates_null =
    call.Function().GetNullHandling() ==
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING;
  bool has_input = false;
  for (const auto& child : call.GetChildren()) {
    switch (child->GetExpressionClass()) {
      case duckdb::ExpressionClass::BOUND_REF:
        has_input = true;
        break;
      case duckdb::ExpressionClass::BOUND_CONSTANT: {
        const auto& value =
          child->Cast<duckdb::BoundConstantExpression>().GetValue();
        if (propagates_null && value.IsNull()) {
          return false;
        }
      } break;
      default:
        if (!IsDirectCall(*child)) {
          return false;
        }
        has_input = true;
        break;
    }
  }
  return has_input;
}

template<TokenLayout Layout>
void EmitTerm(TokenSink& sink, const duckdb::string_t& term) {
  sink.Emit<Layout>(term.GetData(), static_cast<uint32_t>(term.GetSize()));
}

struct ResultRows {
  explicit ResultRows(const duckdb::Vector& result) {
    result.ToUnifiedFormat(rows);
    if (result.GetType().id() != duckdb::LogicalTypeId::LIST) {
      terms = duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(rows);
      return;
    }
    entries = duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(rows);
    duckdb::ListVector::GetChild(result).ToUnifiedFormat(elements);
    terms = duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(elements);
  }

  bool Valid(uint32_t row) const {
    return rows.validity.RowIsValid(rows.sel->get_index(row));
  }

  template<TokenLayout Layout>
  void Emit(uint32_t row, TokenSink& sink) const {
    const auto idx = rows.sel->get_index(row);
    if (!rows.validity.RowIsValid(idx)) {
      return;
    }
    if (!entries) {
      EmitTerm<Layout>(sink, terms[idx]);
      return;
    }
    const auto entry = entries[idx];
    for (duckdb::idx_t k = 0; k < entry.length; ++k) {
      const auto element = elements.sel->get_index(entry.offset + k);
      if (elements.validity.RowIsValid(element)) {
        EmitTerm<Layout>(sink, terms[element]);
      }
    }
  }

  duckdb::UnifiedVectorFormat rows;
  duckdb::UnifiedVectorFormat elements;
  const duckdb::string_t* terms = nullptr;
  const duckdb::list_entry_t* entries = nullptr;
};

}  // namespace

struct SqlCall {
  struct Child;

  struct Node {
    Node(const duckdb::Expression& expr, duckdb::ExpressionState& node_state,
         const duckdb::Vector& input, TrackedAllocator<> allocator,
         ArenaAllocator& arena) {
      if (!IsDirectCall(expr)) {
        const auto& type = input.GetType();
        args.InitializeEmpty(std::span{&type, 1});
        args.data[0].Reference(input);
        return;
      }
      const auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
      function = &call.Function().GetCallbacks().function;
      state = &node_state;
      const auto& exprs = call.GetChildren();
      TrackedVector<duckdb::LogicalType> types{arena.Account()};
      types.reserve(exprs.size());
      for (const auto& child : exprs) {
        types.push_back(child->GetReturnType());
      }
      args.InitializeEmpty(types);
      size_t nested = 0;
      for (uint32_t i = 0; i < exprs.size(); ++i) {
        const auto& child = *exprs[i];
        switch (child.GetExpressionClass()) {
          case duckdb::ExpressionClass::BOUND_REF:
            args.data[i].Reference(input);
            break;
          case duckdb::ExpressionClass::BOUND_CONSTANT:
            args.data[i].Reference(
              child.Cast<duckdb::BoundConstantExpression>().GetValue(),
              duckdb::count_t(1));
            break;
          default:
            ++nested;
            break;
        }
      }
      uint32_t next = 0;
      children = containers::Fixed<Child>{
        arena, nested, std::piecewise_construct, [&](size_t) {
          while (!IsNestedCall(*exprs[next])) {
            ++next;
          }
          const uint32_t i = next++;
          return std::make_tuple(
            i, std::cref(*exprs[i]), std::ref(*node_state.child_states[i]),
            std::cref(input), std::ref(allocator), std::ref(arena));
        }};
    }

    void Run(uint32_t count, duckdb::Vector& out) {
      for (auto& child : children) {
        auto& slot = args.data[child.arg];
        slot.ResetFromCache(child.cache);
        child.node.Run(count, slot);
      }
      args.SetChildCardinality(count);
      (*function)(args, *state, out);
      duckdb::FlatVector::SetSize(out, count);
    }

    const duckdb::scalar_function_t* function = nullptr;
    duckdb::ExpressionState* state = nullptr;
    duckdb::DataChunk args;
    containers::Fixed<Child> children;
  };

  struct Child {
    Child(uint32_t arg, const duckdb::Expression& expr,
          duckdb::ExpressionState& state, const duckdb::Vector& input,
          TrackedAllocator<> allocator, ArenaAllocator& arena)
      : arg{arg},
        cache{allocator, expr.GetReturnType()},
        node{expr, state, input, allocator, arena} {}

    uint32_t arg;
    duckdb::VectorCache cache;
    Node node;
  };

  SqlCall(duckdb::ClientContext& ctx, const duckdb::Expression& expr,
          const duckdb::LogicalType& input, TrackedAllocator<> alloc)
    : executor{ctx, expr},
      result_cache{executor.GetAllocator(), expr.GetReturnType()},
      result{result_cache},
      arena{alloc},
      root{
        expr, *executor.GetStates()[0]->root_state,
        duckdb::Vector{
          input, reinterpret_cast<duckdb::data_ptr_t>(values.data()), kBatch},
        executor.GetAllocator(), arena} {}

  void Run(uint32_t count) {
    result.ResetFromCache(result_cache);
    if (root.function) {
      root.Run(count, result);
      return;
    }
    root.args.SetChildCardinality(count);
    executor.ExecuteExpression(root.args, result);
  }

  size_t MemoryUsage() const noexcept {
    return sizeof(SqlCall) + result.GetAllocationSize();
  }

  std::array<duckdb::string_t, kBatch> values;
  std::array<uint32_t, kBatch> rows;
  duckdb::ExpressionExecutor executor;
  duckdb::VectorCache result_cache;
  duckdb::Vector result;
  ArenaAllocator arena;
  Node root;
};

namespace {

TrackedUniquePtr<SqlCall> BindCall(duckdb::ClientContext& ctx,
                                   BoundSqlExpression& expression,
                                   std::string_view owner,
                                   const duckdb::LogicalType& input,
                                   TrackedAllocator<> alloc) {
  const auto& expr = expression.Get(ctx, owner);
  try {
    return MakeTrackedUnique<SqlCall>(alloc, ctx, expr, input, alloc);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
}

}  // namespace

BoundSql BindSql(BindContext& ctx, std::string_view owner,
                 std::string_view text, const duckdb::LogicalType& input,
                 absl::FunctionRef<std::unique_ptr<duckdb::Expression>(
                   std::unique_ptr<duckdb::Expression>)>
                   shape) {
  const auto parsed = ParseInputExpression(owner, text);
  std::unique_ptr<duckdb::Expression> bound;
  RunInTransaction(ctx.client, [&] {
    bound = shape(BindInputExpression(ctx, owner, *parsed, input));
  });
  if (!ctx.row_alone(*bound)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG(owner, ": the expression depends on the session"),
                    ERR_HINT("Its result must follow from the value alone, "
                             "not from settings such as TimeZone or "
                             "bytea_output."));
  }
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer::Serialize(*bound, stream);
  auto type = bound->GetReturnType();
  return {
    .expression = MakeTrackedShared<BoundSqlExpression>(
      GlobalAccount(), GlobalAccount(),
      std::string_view{reinterpret_cast<const char*>(stream.GetData()),
                       stream.GetPosition()},
      std::move(bound)),
    .type = std::move(type),
  };
}

BoundSqlExpression::BoundSqlExpression(TrackedAllocator<> alloc,
                                       std::string_view bytes,
                                       std::unique_ptr<duckdb::Expression> expr)
  : _bytes{bytes, TrackedAllocator<char>{alloc}}, _expr{std::move(expr)} {}

BoundSqlExpression::~BoundSqlExpression() = default;

const duckdb::Expression& BoundSqlExpression::Get(duckdb::ClientContext& ctx,
                                                  std::string_view owner) {
  const absl::MutexLock lock{&_mutex};
  if (!_expr) {
    duckdb::MemoryStream stream{
      reinterpret_cast<duckdb::data_ptr_t>(_bytes.data()), _bytes.size()};
    duckdb::bound_parameter_map_t params;
    std::unique_ptr<duckdb::Expression> expr;
    RunInTransaction(ctx, [&] {
      try {
        expr = duckdb::BinaryDeserializer::Deserialize<duckdb::Expression>(
          stream, ctx, params);
      } catch (const std::exception& e) {
        irs::pg::ThrowWithContext(owner, e);
      }
    });
    _expr = std::move(expr);
  }
  return *_expr;
}

SqlTokenizer::SqlTokenizer(TrackedAllocator<> alloc, const Options& options,
                           const MakeContext& ctx)
  : Tokenizer{alloc, ResolveTraits(options)},
    _expression{options.bound},
    _input{ctx.input} {
  SDB_ASSERT(_expression);
}

SqlTokenizer::~SqlTokenizer() = default;

Tokenizer::ptr SqlTokenizer::Make(const Options& options,
                                  const MakeContext& ctx) {
  return MakeTrackedObject<SqlTokenizer>(ctx.alloc, options, ctx);
}

TokenizerOptions SqlTokenizer::Bind(Options def,
                                    const duckdb::LogicalType& input,
                                    BindContext& ctx) {
  const duckdb::LogicalType text{TextOrBytes(type_name(), input)};
  auto bound = BindSql(ctx, type_name(), def.expression, text, [&](auto expr) {
    return AsTokens(ctx.client, std::move(expr));
  });
  def.list = bound.type.id() == duckdb::LogicalTypeId::LIST;
  const auto term_type = ElementType(bound.type).id();
  def.bound = std::move(bound.expression);
  return {.config = std::move(def), .term_type = term_type};
}

void SqlTokenizer::Bind(duckdb::ClientContext& ctx) {
  _call = BindCall(ctx, *_expression, type_name(), _input, Scratch());
}

void SqlTokenizer::Unbind() noexcept { _call.reset(); }

size_t SqlTokenizer::MemoryUsage() const noexcept {
  return _call ? _call->MemoryUsage() : 0;
}

bool SqlTokenizer::Fill(const duckdb::string_t& value, TokenSink& sink,
                        FillCtx ctx) {
  SDB_ASSERT(_call);
  auto& call = *_call;
  call.values[0] = value;
  call.Run(1);
  const ResultRows rows{call.result};
  if (!rows.Valid(0)) {
    return false;
  }
  Resolve(ctx.layout, [&]<TokenLayout Layout>()
                        IRS_FORCE_INLINE { rows.Emit<Layout>(0, sink); });
  return true;
}

void SqlTokenizer::Fill(const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
                        doc_id_t first_doc, TokenSink& sink, FillCtx ctx) {
  SDB_ASSERT(ctx.layout != TokenLayout::TermsPosOffs);
  SDB_ASSERT(_call);
  auto& call = *_call;
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(fmt);
  Resolve(ctx.layout, [&]<TokenLayout Layout>() IRS_FORCE_INLINE {
    for (uint32_t base = 0; base < count; base += kBatch) {
      uint32_t staged = 0;
      ForEachValidRow(fmt, duckdb::idx_t{base}, std::min(kBatch, count - base),
                      [&](uint32_t i, uint32_t idx) {
                        call.values[staged] = data[idx];
                        call.rows[staged] = base + i;
                        ++staged;
                        return true;
                      });
      if (staged == 0) {
        continue;
      }
      call.Run(staged);
      const ResultRows rows{call.result};
      for (uint32_t v = 0; v < staged; ++v) {
        sink.BeginValue(first_doc + call.rows[v], 0);
        if (rows.Valid(v)) {
          rows.Emit<Layout>(v, sink);
        } else {
          sink.RejectValue();
        }
        sink.EndValue();
      }
    }
  });
}

namespace {

bool Accepted(const duckdb::UnifiedVectorFormat& verdicts, uint32_t row) {
  const auto idx = verdicts.sel->get_index(row);
  return verdicts.validity.RowIsValid(idx) &&
         duckdb::UnifiedVectorFormat::GetData<bool>(verdicts)[idx];
}

}  // namespace

SqlPredicate::SqlPredicate(std::string_view owner,
                           std::shared_ptr<BoundSqlExpression> expression,
                           duckdb::LogicalTypeId input,
                           TrackedAllocator<> alloc)
  : _owner{owner},
    _expression{std::move(expression)},
    _input{input},
    _alloc{alloc} {
  SDB_ASSERT(_expression);
}

SqlPredicate::~SqlPredicate() = default;

void SqlPredicate::Bind(duckdb::ClientContext& ctx) {
  _call = BindCall(ctx, *_expression, _owner, _input, _alloc);
}

void SqlPredicate::Unbind() noexcept { _call.reset(); }

size_t SqlPredicate::MemoryUsage() const noexcept {
  return _call ? _call->MemoryUsage() : 0;
}

bool SqlPredicate::Test(const duckdb::string_t& value) {
  SDB_ASSERT(_call);
  auto& call = *_call;
  call.values[0] = value;
  call.Run(1);
  duckdb::UnifiedVectorFormat verdicts;
  call.result.ToUnifiedFormat(verdicts);
  return Accepted(verdicts, 0);
}

bool SqlPredicate::Apply(const duckdb::string_t* terms, uint32_t count,
                         uint64_t* valid) {
  SDB_ASSERT(_call);
  auto& call = *_call;
  bool all_kept = true;
  uint32_t staged = 0;
  const auto flush = [&] {
    call.Run(staged);
    duckdb::UnifiedVectorFormat verdicts;
    call.result.ToUnifiedFormat(verdicts);
    for (uint32_t v = 0; v < staged; ++v) {
      if (!Accepted(verdicts, v)) {
        const uint32_t row = call.rows[v];
        valid[row >> 6] &= ~(uint64_t{1} << (row & 63));
        all_kept = false;
      }
    }
    staged = 0;
  };
  for (uint32_t i = 0; i < count; ++i) {
    if (((valid[i >> 6] >> (i & 63)) & 1) == 0) {
      continue;
    }
    call.values[staged] = terms[i];
    call.rows[staged] = i;
    if (++staged == kBatch) {
      flush();
    }
  }
  if (staged != 0) {
    flush();
  }
  return all_kept;
}

}  // namespace irs::analysis
