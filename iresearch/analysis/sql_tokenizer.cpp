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
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/vector_cache.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/common/vector_size.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/column_definition.hpp>
#include <duckdb/parser/column_list.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression_binder/check_binder.hpp>
#include <memory>
#include <vector>

#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/utils/pg/error_mapping.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/static_strings.hpp"

namespace irs::analysis {
namespace {

constexpr std::string_view kInputColumn = "input";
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
  duckdb::vector<duckdb::unique_ptr<duckdb::ParsedExpression>> exprs;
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

duckdb::unique_ptr<duckdb::Expression> BindInputExpression(
  duckdb::ClientContext& ctx, std::string_view owner,
  const duckdb::ParsedExpression& parsed, const duckdb::LogicalType& input) {
  VerifyFunctionsExist(ctx, owner, parsed);
  auto expr = parsed.Copy();
  auto binder = duckdb::Binder::CreateBinder(ctx);
  duckdb::ColumnList columns;
  columns.AddColumn(
    duckdb::ColumnDefinition{duckdb::Identifier{kInputColumn}, input});
  duckdb::physical_index_set_t bound_columns;
  duckdb::CheckBinder check_binder{*binder, ctx, duckdb::Identifier{owner},
                                   columns, bound_columns};
  check_binder.target_type =
    duckdb::LogicalType{duckdb::LogicalTypeId::INVALID};
  duckdb::unique_ptr<duckdb::Expression> bound;
  try {
    bound = check_binder.Bind(expr);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
  if (bound->IsVolatile()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG(owner, ": volatile expressions are not allowed"));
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

duckdb::unique_ptr<duckdb::Expression> AsTokens(
  duckdb::ClientContext& ctx, duckdb::unique_ptr<duckdb::Expression> bound) {
  const auto& type = bound->GetReturnType();
  const auto id = type.id();
  const bool list =
    id == duckdb::LogicalTypeId::LIST || id == duckdb::LogicalTypeId::ARRAY;
  const auto element = id == duckdb::LogicalTypeId::LIST
                         ? duckdb::ListType::GetChildType(type).id()
                       : id == duckdb::LogicalTypeId::ARRAY
                         ? duckdb::ArrayType::GetChildType(type).id()
                         : id;
  const duckdb::LogicalType term{element == duckdb::LogicalTypeId::BLOB
                                   ? duckdb::LogicalTypeId::BLOB
                                   : duckdb::LogicalTypeId::VARCHAR};
  if (id != duckdb::LogicalTypeId::ARRAY && element == term.id()) {
    return bound;
  }
  return duckdb::BoundCastExpression::AddCastToType(
    ctx, std::move(bound), list ? duckdb::LogicalType::LIST(term) : term);
}

template<typename Shape>
BoundSql BindAs(BindContext& ctx, std::string_view owner, std::string_view text,
                const duckdb::LogicalType& input, Shape&& shape) {
  const auto parsed = ParseInputExpression(owner, text);
  duckdb::unique_ptr<duckdb::Expression> bound;
  RunInTransaction(ctx.client, [&] {
    bound = BindInputExpression(ctx.client, owner, *parsed, input);
    try {
      bound = shape(std::move(bound));
    } catch (const std::exception& e) {
      irs::pg::ThrowWithContext(owner, e);
    }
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
  return {
    .bytes = std::string{reinterpret_cast<const char*>(stream.GetData()),
                         stream.GetPosition()},
    .type = bound->GetReturnType(),
  };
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
  struct Node;

  struct Child {
    uint32_t arg;
    duckdb::VectorCache cache;
    std::unique_ptr<Node> node;
  };

  struct Node {
    Node(const duckdb::Expression& expr, duckdb::ExpressionState& node_state,
         const duckdb::Vector& input, duckdb::Allocator& allocator) {
      if (!IsDirectCall(expr)) {
        const auto& type = input.GetType();
        args.InitializeEmpty(std::span{&type, 1});
        args.data[0].Reference(input);
        return;
      }
      const auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
      function = call.Function().GetFunctionCallback();
      state = &node_state;
      const auto& exprs = call.GetChildren();
      duckdb::vector<duckdb::LogicalType> types;
      types.reserve(exprs.size());
      for (const auto& child : exprs) {
        types.push_back(child->GetReturnType());
      }
      args.InitializeEmpty(types);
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
            children.push_back(
              {i, duckdb::VectorCache{allocator, child.GetReturnType()},
               std::make_unique<Node>(child, *node_state.child_states[i], input,
                                      allocator)});
            break;
        }
      }
    }

    void Run(uint32_t count, duckdb::Vector& out) {
      for (auto& child : children) {
        auto& slot = args.data[child.arg];
        slot.ResetFromCache(child.cache);
        child.node->Run(count, slot);
      }
      args.SetChildCardinality(count);
      function(args, *state, out);
      duckdb::FlatVector::SetSize(out, count);
    }

    duckdb::scalar_function_t function;
    duckdb::ExpressionState* state = nullptr;
    duckdb::DataChunk args;
    std::vector<Child> children;
  };

  SqlCall(duckdb::ClientContext& ctx, const duckdb::Expression& expr,
          const duckdb::LogicalType& input)
    : executor{ctx, expr},
      result_cache{executor.GetAllocator(), expr.GetReturnType()},
      result{result_cache},
      root{
        expr, *executor.GetStates()[0]->root_state,
        duckdb::Vector{
          input, reinterpret_cast<duckdb::data_ptr_t>(values.data()), kBatch},
        executor.GetAllocator()} {}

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
  Node root;
};

BoundSql BindSql(BindContext& ctx, std::string_view owner,
                 std::string_view text, const duckdb::LogicalType& input) {
  return BindAs(ctx, owner, text, input, [](auto bound) { return bound; });
}

duckdb::shared_ptr<SqlExpression> SqlExpression::Get(
  duckdb::SharedObjectCache& cache, std::string_view bound) {
  return cache.GetOrBuild<SqlExpression>(
    bound, [&] { return duckdb::make_uniq<SqlExpression>(bound); });
}

SqlExpression::SqlExpression(std::string_view bound) : _bound{bound} {}

SqlExpression::~SqlExpression() = default;

const duckdb::Expression& SqlExpression::Deserialize(duckdb::ClientContext& ctx,
                                                     std::string_view owner) {
  const absl::MutexLock lock{&_mutex};
  if (!_expr) {
    duckdb::MemoryStream stream{
      reinterpret_cast<duckdb::data_ptr_t>(_bound.data()), _bound.size()};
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
    _bound = {};
  }
  return *_expr;
}

SqlTokenizer::SqlTokenizer(const Bound& bound, const MakeContext& ctx)
  : Tokenizer{TraitsFor(bound)},
    _expression{SqlExpression::Get(ctx.cache, bound.bound)},
    _input{ctx.input} {
  SDB_ASSERT(!bound.bound.empty());
}

SqlTokenizer::~SqlTokenizer() = default;

Tokenizer::ptr SqlTokenizer::Make(const Bound& bound, const MakeContext& ctx) {
  return std::make_unique<SqlTokenizer>(bound, ctx);
}

BoundTokenizerOptions SqlTokenizer::Bind(Options def,
                                         const duckdb::LogicalType& input,
                                         BindContext& ctx) {
  const duckdb::LogicalType text{TextOrBytes(type_name(), input)};
  auto bound = BindAs(ctx, type_name(), def.expression, text, [&](auto expr) {
    return AsTokens(ctx.client, std::move(expr));
  });
  const bool list = bound.type.id() == duckdb::LogicalTypeId::LIST;
  const auto term_type =
    list ? duckdb::ListType::GetChildType(bound.type).id() : bound.type.id();
  return {.config = Bound{.list = list, .bound = std::move(bound.bytes)},
          .term_type = term_type};
}

void SqlTokenizer::Bind(duckdb::ClientContext& ctx) {
  const auto& expr = _expression->Deserialize(ctx, type_name());
  try {
    _call = std::make_unique<SqlCall>(ctx, expr, _input);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(type_name(), e);
  }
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

SqlPredicate::SqlPredicate(std::string_view owner, std::string_view bound,
                           duckdb::LogicalTypeId input,
                           duckdb::SharedObjectCache& cache)
  : _owner{owner},
    _expression{SqlExpression::Get(cache, bound)},
    _input{input} {
  SDB_ASSERT(!bound.empty());
}

SqlPredicate::~SqlPredicate() = default;

void SqlPredicate::Bind(duckdb::ClientContext& ctx) {
  const auto& expr = _expression->Deserialize(ctx, _owner);
  try {
    _call = std::make_unique<SqlCall>(ctx, expr, _input);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(_owner, e);
  }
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
