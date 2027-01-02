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

#include "server/function/search/ts_offsets.hpp"

#include <absl/algorithm/container.h>

#include <limits>
#include <memory>
#include <numeric>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizers/sparse_ngram.hpp"
#include "iresearch/analysis/tokenizers/union.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/rules/optimizer.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/dml/insert_limits.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/search/highlight/memory_index.hpp"
#include "server/function/search/search.hpp"
#include "server/function/search/tokenizer_functions.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace sdb::connector {

bool OffsetsBindData::Equals(const duckdb::FunctionData& other) const {
  const auto& o = irs::utils::downCast<OffsetsBindData>(other);
  return config == o.config && column_id == o.column_id &&
         dict_tokenizer == o.dict_tokenizer && limit == o.limit &&
         filter == o.filter;
}

namespace {

constexpr ColumnId kStandaloneColumnId = kMaxRealColumnIdValue + 4;
constexpr irs::field_id kStandaloneSyntheticColumnId =
  kMaxRealColumnIdValue + 5;

class SortingOffsetTokenizer final
  : public irs::analysis::TypedTokenizer<SortingOffsetTokenizer> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "sorting_offset_tokenizer";
  }

  explicit SortingOffsetTokenizer(irs::analysis::TokenizerPool::Lease inner)
    : TypedTokenizer{irs::TokenTraits{.offsets = true}},
      _inner{std::move(inner)} {}

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    if (!_analyzer.Analyze(*_inner, raw, _tokens)) {
      return false;
    }
    const auto terms = _tokens.terms();
    const auto starts = _tokens.offs_start();
    const auto ends = _tokens.offs_end();
    _order.resize(terms.size());
    absl::c_iota(_order, 0);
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
  irs::analysis::TokenizerPool::Lease _inner;
  irs::ValueAnalyzer _analyzer;
  irs::ValueTokens<irs::TokenLayout::TermsPosOffs> _tokens{
    irs::TokenTraits{.offsets = true}};
  irs::TrackedVector<uint32_t> _order;
};

irs::analysis::TokenizerPool::Lease EnsureOffsets(
  irs::analysis::TokenizerPool::Lease tokenizer) {
  const auto id = tokenizer->type();
  if (id == irs::Type<irs::analysis::UnionTokenizer>::id()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ts_offsets()/ts_highlight() is not supported for this "
              "dictionary: its tokenizer does not produce text offsets"));
  }
  if (id == irs::Type<irs::analysis::SparseNGramTokenizer>::id()) {
    return {new SortingOffsetTokenizer(std::move(tokenizer)),
            irs::analysis::TokenizerPool::Deleter{}};
  }
  return tokenizer;
}

struct OffsetsLocalState final : duckdb::FunctionLocalState {
  explicit OffsetsLocalState(const OffsetsBindData& data)
    : bind{data},
      memory_index{highlight::LightweightMemoryIndex::Create(data.filter,
                                                             data.column_id)} {}

  const OffsetsBindData& bind;
  highlight::LightweightMemoryIndex memory_index;
  irs::analysis::TokenizerPool::Lease tokens;
};

}  // namespace

std::unique_ptr<duckdb::FunctionLocalState> InitOffsetsLocalState(
  duckdb::ExpressionState&, const duckdb::BoundFunctionExpression&,
  duckdb::FunctionData* bind_data) {
  if (!bind_data) {
    return nullptr;
  }
  const auto& bind = irs::utils::downCast<OffsetsBindData>(*bind_data);
  if (!bind.filter) {
    return nullptr;
  }
  return std::make_unique<OffsetsLocalState>(bind);
}

void OffsetsScalarFn(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  auto local = duckdb::ExecuteFunctionState::GetFunctionState(state);
  if (!local) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets() requires an inverted index scan in the same "
              "sub-query"),
      ERR_HINT("Add `WHERE <col> @@ <tsquery>` on the column being looked "
               "up, or use the standalone ts_offsets(dict, body, filter) "
               "form."));
  }
  const auto count = args.size();

  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& child = duckdb::ListVector::GetChildMutable(result);
  child.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  duckdb::ListVector::SetListSize(result, 0);

  if (count == 0) {
    return;
  }

  auto& local_state = irs::utils::downCast<OffsetsLocalState>(*local);
  const auto& bind = local_state.bind;
  auto& tokens = local_state.tokens;
  if (!tokens) {
    auto& context = state.GetContext();
    tokens = EnsureOffsets(
      bind.IsStandalone()
        ? irs::analysis::TokenizerPool::Acquire(bind.dict_tokenizer, context)
        : bind.config->Acquire(context, bind.column_id).analyzer);
  }

  SDB_ASSERT(args.ColumnCount() >= 2);
  auto bodies = args.data[1].Values<duckdb::string_t>();

  auto& index = local_state.memory_index;
  auto& sink = index.Begin(tokens->Traits());
  for (duckdb::idx_t r = 0; r < count; ++r) {
    auto body = bodies[r];
    if (!body.IsValid()) {
      continue;
    }
    const auto& text = body.GetValue();
    if (text.GetSize() > 0) {
      tokens->Fill(text, static_cast<irs::doc_id_t>(r), sink,
                   {irs::TokenLayout::TermsPosOffs});
    }
  }
  index.Write(static_cast<uint32_t>(count), bind.limit, result);
}

namespace {

int64_t EvalOptionalLimit(const duckdb::BindScalarFunctionInput& input,
                          duckdb::idx_t index) {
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
  const std::shared_ptr<irs::analysis::TokenizerPool>& dict_tokenizer,
  duckdb::optional_ptr<duckdb::Binder> binder) {
  static constexpr duckdb::idx_t kSyntheticTableIdx = 0;
  static constexpr duckdb::idx_t kSyntheticColumnIdx = 0;

  auto body_ref = std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{"synthetic_body"}, duckdb::LogicalType::VARCHAR,
    duckdb::ColumnBinding{duckdb::TableIndex{kSyntheticTableIdx},
                          duckdb::ProjectionIndex{kSyntheticColumnIdx}});

  std::vector<std::unique_ptr<duckdb::Expression>> at_at_children;
  at_at_children.push_back(std::move(body_ref));
  at_at_children.push_back(tsquery_expr.Copy());

  duckdb::ScalarFunction at_at(duckdb::Identifier{kTSQueryMatch}, {},
                               duckdb::LogicalType::BOOLEAN, nullptr);
  duckdb::BoundScalarFunction bound_at_at(at_at);
  bound_at_at.SetName(duckdb::Identifier{kTSQueryMatch});
  auto match_expr = std::make_unique<duckdb::BoundFunctionExpression>(
    std::move(bound_at_at), std::move(at_at_children), nullptr);
  if (binder) {
    match_expr->SetScope(binder->GetRunScope());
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

  auto root = std::make_unique<irs::BooleanFilter>();
  std::unique_ptr<duckdb::Expression> match_owner = std::move(match_expr);
  std::span<const std::unique_ptr<duckdb::Expression>> conjuncts{&match_owner,
                                                                 1};
  if (auto s =
        MakeSearchFilter(*root, conjuncts, column_getter, context, {}, nullptr);
      !s.ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(s.message()));
  }
  irs::Filter::ptr filter = std::move(root);
  EnsureIncludeSides(*filter);
  irs::Optimize(filter,
                {.analyzed_fields = {static_cast<irs::field_id>(column_id)}});
  return filter;
}

std::unique_ptr<duckdb::FunctionData> OffsetsStandaloneBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  SDB_ASSERT(arguments.size() == 3 || arguments.size() == 4);

  if (arguments[2]->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  const auto dict_name = duckdb::StringValue::Get(input.GetNonNullConstant(0));
  const auto* dict = BindDictionary(input, dict_name);
  if (!dict) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(): text search dictionary not found: ", dict_name));
  }

  auto bind = std::make_unique<OffsetsBindData>();
  bind->column_id = kStandaloneColumnId;
  bind->dict_tokenizer = BindDictionaryForCall(
    context, input.GetBoundFunction(), *dict, duckdb::LogicalType::VARCHAR);
  bind->filter = BuildFilterFromTSQuery(
    context, *arguments[2], bind->column_id, bind->dict_tokenizer,
    input.HasBinder() ? &input.GetBinder() : nullptr);
  constexpr size_t kDefaultOffsetsLimit = 1 << 12;
  bind->limit = kDefaultOffsetsLimit;
  if (arguments.size() == 4) {
    const auto raw_limit = static_cast<size_t>(EvalOptionalLimit(input, 3));
    bind->limit =
      raw_limit > 0 ? raw_limit : std::numeric_limits<size_t>::max();
  }

  arguments[2] = std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value{MakeTSQueryType()});
  return bind;
}

}  // namespace sdb::connector
