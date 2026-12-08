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

#include "connector/functions/ts_offsets.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <iresearch/analysis/sparse_ngram_tokenizer.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/analysis/union_tokenizer.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <memory>
#include <numeric>
#include <span>
#include <vector>

#include "catalog/catalog.h"
#include "connector/common.h"
#include "connector/functions/search.h"
#include "connector/functions/tokenizer_functions.h"
#include "connector/highlight/highlight_types.h"
#include "connector/highlight/memory_index.h"
#include "connector/offsets_collector.hpp"
#include "connector/offsets_writer.hpp"
#include "connector/search_filter_builder.hpp"
#include "pg/connection_context.h"
#include "search/memory_account.h"

namespace sdb::connector {

bool OffsetsBindData::Equals(const duckdb::FunctionData& other) const {
  const auto& o = other.Cast<OffsetsBindData>();
  return config == o.config && column_id == o.column_id &&
         dict_tokenizer == o.dict_tokenizer && limit == o.limit &&
         filter == o.filter;
}

namespace {

constexpr irs::field_id kStandaloneFieldId = kMaxRealColumnIdValue + 4;
constexpr irs::field_id kStandaloneSyntheticColumnId =
  kMaxRealColumnIdValue + 5;
constexpr ColumnId kStandaloneColumnId{kStandaloneFieldId};

class SortingOffsetTokenizer final
  : public irs::analysis::TypedTokenizer<SortingOffsetTokenizer> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "sorting_offset_tokenizer";
  }

  SortingOffsetTokenizer(irs::TrackedAllocator<> alloc,
                         catalog::Tokenizer::TokenizerWrapper inner)
    : TypedTokenizer{alloc, irs::TokenTraits{.offsets = true}},
      _inner{std::move(inner)},
      _budget{alloc} {}

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    if (!_analyzer.Analyze(*_inner, raw, _tokens)) {
      return false;
    }
    const auto terms = _tokens.terms();
    const auto starts = _tokens.offs_start();
    const auto ends = _tokens.offs_end();
    _order.resize(terms.size());
    std::iota(_order.begin(), _order.end(), uint32_t{0});
    absl::c_sort(_order, [&](uint32_t l, uint32_t r) {
      if (starts[l] != starts[r]) {
        return starts[l] < starts[r];
      }
      if (ends[l] != ends[r]) {
        return ends[l] < ends[r];
      }
      return terms[l].AsBytesView() < terms[r].AsBytesView();
    });
    for (const auto i : _order) {
      sink.Emit<Layout>(raw, terms[i].GetData(),
                        static_cast<uint32_t>(terms[i].GetSize()),
                        irs::Offs{starts[i], ends[i]});
    }
    return true;
  }

 private:
  catalog::Tokenizer::TokenizerWrapper _inner;
  irs::LocalBudget _budget;
  irs::ValueAnalyzer _analyzer{irs::TrackedAllocator<>{_budget}};
  irs::ValueTokens<irs::TokenLayout::TermsPosOffs> _tokens{
    irs::TokenTraits{.offsets = true}, irs::TrackedAllocator<>{_budget}};
  std::vector<uint32_t> _order;
};

catalog::Tokenizer::TokenizerWrapper EnsureOffsets(
  catalog::Tokenizer::TokenizerWrapper tokenizer) {
  const auto id = tokenizer->type();
  if (id == irs::Type<irs::analysis::UnionTokenizer>::id()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ts_offsets()/ts_highlight() is not supported for this "
              "dictionary: its tokenizer does not produce text offsets"));
  }
  if (id == irs::Type<irs::analysis::SparseNGramTokenizer>::id()) {
    const auto alloc = tokenizer->get_allocator();
    return irs::analysis::TokenizerPool::Unpooled(
      irs::MakeTrackedObject<SortingOffsetTokenizer>(alloc,
                                                     std::move(tokenizer)));
  }
  return tokenizer;
}

constexpr auto kOffsetsFeatures =
  irs::IndexFeatures::Freq | irs::IndexFeatures::Pos | irs::IndexFeatures::Offs;

struct IndexField {
  void Reset(ColumnId column_id,
             catalog::Tokenizer::TokenizerWrapper analyzer) {
    id = static_cast<irs::field_id>(column_id);
    tokens = EnsureOffsets(std::move(analyzer));
  }

  irs::field_id Id() const noexcept { return id; }

  irs::field_id id{irs::field_limits::invalid()};
  catalog::Tokenizer::TokenizerWrapper tokens;
};

struct OffsetsLocalState final : duckdb::FunctionLocalState {
  explicit OffsetsLocalState(irs::TrackedAllocator<> alloc)
    : memory_index{alloc}, budget{alloc} {}

  highlight::MemoryIndex memory_index;
  IndexField field;
  irs::LocalBudget budget;
  irs::QueryMemory query_memory{budget};
  irs::PlanMemory plan_memory{budget};
  std::vector<irs::QueryBuilder::ptr> leaves;
};

auto& EnsureField(duckdb::ClientContext& context,
                  OffsetsLocalState& local_state, const OffsetsBindData& bind) {
  if (local_state.field.tokens) {
    return local_state.field;
  }

  auto column_id = kStandaloneColumnId;
  catalog::Tokenizer::TokenizerWrapper wrapper;
  if (bind.IsStandalone()) {
    wrapper =
      irs::analysis::TokenizerPool::Acquire(bind.dict_tokenizer, context);
  } else {
    wrapper =
      bind.tokenizers.Acquire(static_cast<irs::field_id>(bind.column_id))
        .analyzer;
    column_id = bind.column_id;
  }

  local_state.field.Reset(column_id, std::move(wrapper));
  return local_state.field;
}

}  // namespace

duckdb::unique_ptr<duckdb::FunctionLocalState> InitOffsetsLocalState(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression&,
  duckdb::FunctionData*) {
  return duckdb::make_uniq<OffsetsLocalState>(
    state.HasContext() ? search::SessionAccount(state.GetContext())
                       : irs::GlobalAccount());
}

void OffsetsScalarFn(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  auto& expr = state.expr.Cast<duckdb::BoundFunctionExpression>();
  if (!expr.BindInfo() || !expr.BindInfo()->Cast<OffsetsBindData>().filter) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets() requires an inverted index scan in the same "
              "sub-query"),
      ERR_HINT("Add `WHERE <col> @@ <tsquery>` on the column being looked "
               "up, or use the standalone ts_offsets(dict, body, filter) "
               "form."));
  }
  auto& bind = expr.BindInfo()->Cast<OffsetsBindData>();
  auto& local_state = duckdb::ExecuteFunctionState::GetFunctionState(state)
                        ->Cast<OffsetsLocalState>();
  const auto count = args.size();

  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& child = duckdb::ListVector::GetChildMutable(result);
  child.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  duckdb::ListVector::SetListSize(result, 0);

  if (count == 0) {
    return;
  }

  auto& field = EnsureField(state.GetContext(), local_state, bind);

  SDB_ASSERT(args.ColumnCount() >= 2);
  auto bodies = args.data[1].Values<duckdb::string_t>();

  auto segment = local_state.memory_index.IndexChunk(count, [&](auto& doc) {
    const auto traits = field.tokens->Traits();
    const bool ok =
      doc.WithTokens(field.Id(), irs::StringLayout::kStrings, kOffsetsFeatures,
                     nullptr, [&](irs::FieldInverter& fld, irs::TokenSink& w) {
                       fld.Configure(traits);
                       const auto layout = fld.Layout();
                       irs::doc_id_t d = doc.DocId();
                       for (duckdb::idx_t r = 0; r < count; ++r, ++d) {
                         auto body = bodies[r];
                         if (!body.IsValid()) {
                           continue;
                         }
                         const auto& s = body.GetValue();
                         if (s.GetSize() > 0) {
                           field.tokens->Fill(s, d, w, {layout});
                         }
                       }
                     });
    if (!ok) {
      THROW_SQL_ERROR(
        ERR_MSG("could not index the text to highlight: ", doc.Error()));
    }
  });

  const auto view = segment.View();
  auto& leaves = local_state.leaves;
  absl::Cleanup clear_leaves = [&] {
    leaves.clear();
    local_state.plan_memory.Rewind();
    local_state.query_memory.Rewind();
  };
  irs::PreparePositiveLeaves(
    *bind.filter, view,
    {.memory = local_state.query_memory, .needs_terms = true},
    [&](irs::QueryBuilder::ptr query) { leaves.push_back(std::move(query)); });
  FieldEntry entry{.id = field.Id()};
  OffsetsCollector visitor{std::span{&entry, 1}};
  for (const auto& query : leaves) {
    query->Visit(visitor, irs::kNoBoost);
  }

  std::vector<highlight::HitRange> offsets;
  for (duckdb::idx_t r = 0; r < count; ++r) {
    const auto target = static_cast<irs::doc_id_t>(irs::doc_limits::min() + r);
    FillRowOffsets(local_state.plan_memory, entry.state, target, bind.limit,
                   offsets);
    WriteRowOffsets(result, r, offsets);
  }
}

namespace {

bool EvalFoldableVarchar(const duckdb::BindScalarFunctionInput& input,
                         duckdb::idx_t index, const char* arg_name,
                         std::string& out) {
  if (!input.GetArguments()[index]->IsFoldable()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(): ", arg_name, " must be a constant expression"));
  }
  auto val = input.GetConstant(index);
  if (val.IsNull()) {
    return false;
  }
  out = duckdb::StringValue::Get(val);
  return true;
}

int64_t EvalOptionalLimit(const duckdb::BindScalarFunctionInput& input,
                          duckdb::idx_t index) {
  if (!input.GetArguments()[index]->IsFoldable()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(): limit must be a constant integer expression"));
  }
  auto val = input.GetConstant(index);
  if (val.IsNull()) {
    return 0;
  }
  const auto raw = val.GetValue<int32_t>();
  if (raw < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ts_offsets(): limit must be >= 0"));
  }
  return raw;
}

}  // namespace

std::shared_ptr<irs::Filter> BuildFilterFromTSQuery(
  duckdb::ClientContext& context, const duckdb::Expression& tsquery_expr,
  ColumnId column_id,
  const duckdb::shared_ptr<irs::analysis::TokenizerPool>& dict_tokenizer,
  duckdb::optional_ptr<duckdb::Binder> binder) {
  static constexpr duckdb::idx_t kSyntheticTableIdx = 0;
  static constexpr duckdb::idx_t kSyntheticColumnIdx = 0;

  auto body_ref = duckdb::make_uniq<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{"synthetic_body"}, duckdb::LogicalType::VARCHAR,
    duckdb::ColumnBinding{duckdb::TableIndex{kSyntheticTableIdx},
                          duckdb::ProjectionIndex{kSyntheticColumnIdx}});

  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> at_at_children;
  at_at_children.push_back(std::move(body_ref));
  at_at_children.push_back(tsquery_expr.Copy());

  duckdb::ScalarFunction at_at(duckdb::Identifier{kTSQueryMatch}, {},
                               duckdb::LogicalType::BOOLEAN, nullptr);
  duckdb::BoundScalarFunction bound_at_at(at_at);
  bound_at_at.SetName(duckdb::Identifier{kTSQueryMatch});
  auto match_expr = duckdb::make_uniq<duckdb::BoundFunctionExpression>(
    std::move(bound_at_at), std::move(at_at_children), nullptr);
  if (binder) {
    match_expr->BoundRoleMutable() = binder->BoundRole();
    match_expr->BoundSearchPathMutable() = binder->BoundSearchPath();
  }

  auto column_getter = [column_id, dict_tokenizer,
                        &context](const duckdb::BoundColumnRefExpression& ref)
    -> std::optional<SearchColumnInfo> {
    if (ref.Binding().table_index != duckdb::TableIndex{kSyntheticTableIdx} ||
        ref.Binding().column_index !=
          duckdb::ProjectionIndex{kSyntheticColumnIdx}) {
      return std::nullopt;
    }
    SearchColumnInfo info;
    info.field_id = static_cast<irs::field_id>(column_id);
    info.logical_type = duckdb::LogicalType::VARCHAR;
    info.tokenizer.analyzer =
      irs::analysis::TokenizerPool::Acquire(dict_tokenizer, context);
    info.tokenizer.features = irs::IndexFeatures::Freq |
                              irs::IndexFeatures::Pos |
                              irs::IndexFeatures::Offs;
    info.tokenizer.tokenizer_column = kStandaloneSyntheticColumnId;
    return info;
  };

  auto root =
    irs::MakeTrackedObject<irs::BooleanFilter>(search::SessionAccount(context));
  duckdb::unique_ptr<duckdb::Expression> match_owner = std::move(match_expr);
  std::span<const duckdb::unique_ptr<duckdb::Expression>> conjuncts{
    &match_owner, 1};
  if (auto s =
        MakeSearchFilter(*root, conjuncts, column_getter, context, {}, nullptr);
      !s.ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(s.message()));
  }
  irs::Filter::ptr filter = std::move(root);
  EnsureIncludeSides(*filter);
  irs::Optimize(filter);
  return irs::ShareTracked(std::move(filter));
}

duckdb::unique_ptr<duckdb::FunctionData> OffsetsStandaloneBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  SDB_ASSERT(arguments.size() == 3 || arguments.size() == 4);

  std::string dict_name;
  if (!EvalFoldableVarchar(input, 0, "dict", dict_name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ts_offsets(): dict must not be NULL"));
  }

  auto dict = BindDictionary(input, dict_name);
  if (!dict) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(): text search dictionary not found: ", dict_name));
  }

  auto bind = duckdb::make_uniq<OffsetsBindData>();
  bind->dict_tokenizer = BindDictionaryForCall(
    context, input.GetBoundFunction(), *dict, duckdb::LogicalType::VARCHAR);
  bind->filter = BuildFilterFromTSQuery(
    context, *arguments[2], kStandaloneColumnId, bind->dict_tokenizer,
    input.HasBinder() ? &input.GetBinder() : nullptr);
  constexpr size_t kDefaultOffsetsLimit = 1 << 12;
  bind->limit = kDefaultOffsetsLimit;
  if (arguments.size() == 4) {
    const auto raw_limit = static_cast<size_t>(EvalOptionalLimit(input, 3));
    bind->limit =
      raw_limit > 0 ? raw_limit : std::numeric_limits<size_t>::max();
  }

  arguments[2] = duckdb::make_uniq<duckdb::BoundConstantExpression>(
    duckdb::Value{MakeTSQueryType()});
  return bind;
}

}  // namespace sdb::connector
