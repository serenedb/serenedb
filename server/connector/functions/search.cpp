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

#include "connector/functions/search.h"

#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/entry_lookup_info.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/extension_type_info.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/cast/bound_cast_data.hpp>
#include <iresearch/function/cast/default_casts.hpp>
#include <iresearch/function/function_set.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/optimizer/optimizer_extension.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/logical_operator_visitor.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/string.hpp>
#include <iresearch/utils/utf8_utils.hpp>

#include "catalog/entry/inverted_index.h"
#include "catalog/entry/tokenizer.h"
#include "connector/explain_output.h"
#include "connector/functions/minhash.h"
#include "connector/functions/tokenizer_functions.h"
#include "connector/functions/ts_common.hpp"
#include "connector/functions/ts_highlight.h"
#include "connector/functions/ts_lexize.h"
#include "connector/functions/ts_offsets.h"
#include "connector/functions/ts_query.h"
#include "connector/functions/ts_query_codec.h"

namespace sdb::connector {

[[noreturn]] void SearchStubFn(duckdb::DataChunk& /*args*/,
                               duckdb::ExpressionState& /*state*/,
                               duckdb::Vector& /*result*/) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Inverted index function called outside inverted index context. "
            "Use in WHERE clause on a table with an inverted index."));
}

namespace {

[[noreturn]] void ScorerStubFn(duckdb::DataChunk& /*args*/,
                               duckdb::ExpressionState& state,
                               duckdb::Vector& /*result*/) {
  const auto& fn_name =
    state.expr.Cast<duckdb::BoundFunctionExpression>().Function().GetName();
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(fn_name.GetIdentifierName(),
                          "() requires an inverted index scan in the same "
                          "sub-query"));
}

// Each stub needs distinct callback pointers: DuckDB compares
// AggregateFunctions by callbacks only (ignoring name), so sharing one stub set
// would let the binder dedup two term-dict aggregates with the same return type
// (e.g. ts_dict_min/ts_dict_max) into one before the optimizer can claim them.
template<int Tag>
struct TsDictStub {
  static duckdb::idx_t StateSize(duckdb::AggregateStateInput&) { return 1; }
  static void Init(duckdb::AggregateStateInput&, duckdb::data_ptr_t*,
                   duckdb::idx_t) {}
  static void Update(duckdb::Vector[], duckdb::AggregateInputData&,
                     duckdb::idx_t, duckdb::Vector&, duckdb::idx_t) {
    Throw();
  }
  static void Combine(duckdb::Vector&, duckdb::Vector&,
                      duckdb::AggregateInputData&, duckdb::idx_t) {
    Throw();
  }
  static void Finalize(duckdb::Vector&, duckdb::AggregateFinalizeInputData&,
                       duckdb::Vector&, duckdb::idx_t, duckdb::idx_t) {
    Throw();
  }

 private:
  [[noreturn]] static void Throw() {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_dict_agg() family requires an inverted index scan in the "
              "same sub-query (call it over an inverted-indexed column)."));
  }
};

template<int Tag>
void RegisterTsDictStub(duckdb::ExtensionLoader& loader, std::string_view name,
                        const duckdb::LogicalType& ret) {
  duckdb::AggregateFunction fn(
    duckdb::Identifier{name}, {duckdb::LogicalType::ANY}, ret,
    TsDictStub<Tag>::StateSize, TsDictStub<Tag>::Init, TsDictStub<Tag>::Update,
    TsDictStub<Tag>::Combine, TsDictStub<Tag>::Finalize,
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING);
  loader.RegisterFunction(std::move(fn));
}

void RegisterTsDictFunctions(duckdb::ExtensionLoader& loader) {
  const auto list = [](const duckdb::LogicalType& el) {
    return duckdb::LogicalType::LIST(el);
  };
  RegisterTsDictStub<0>(loader, kTsDictAgg, list(duckdb::LogicalType::VARCHAR));
  RegisterTsDictStub<1>(loader, kTsDictRawAgg, list(duckdb::LogicalType::BLOB));
  RegisterTsDictStub<2>(loader, kTsDictCount,
                        list(duckdb::LogicalType::INTEGER));
  RegisterTsDictStub<3>(loader, kTsDictFreq, list(duckdb::LogicalType::BIGINT));
  RegisterTsDictStub<4>(loader, kTsDictScore, list(duckdb::LogicalType::FLOAT));
  RegisterTsDictStub<5>(loader, kTsDictMin, duckdb::LogicalType::VARCHAR);
  RegisterTsDictStub<6>(loader, kTsDictMax, duckdb::LogicalType::VARCHAR);
}

void RegisterScorerFunctions(duckdb::ExtensionLoader& loader) {
  using S = catalog::ScorerOptions;
  using LT = duckdb::LogicalType;
  struct Scorer {
    std::string_view name;
    duckdb::vector<duckdb::LogicalType> params;
  };
  const Scorer scorers[] = {
    {S::Bm25::Owner::type_name(), {LT::DOUBLE, LT::DOUBLE}},
    {S::Tfidf::Owner::type_name(), {LT::BOOLEAN}},
    {S::LmJm::Owner::type_name(), {LT::DOUBLE}},
    {S::LmDirichlet::Owner::type_name(), {LT::DOUBLE}},
    {S::IndriDirichlet::Owner::type_name(), {LT::DOUBLE}},
    {S::Dfi::Owner::type_name(), {LT::VARCHAR}},
    {S::RawBoost::Owner::type_name(), {}},
    {S::RawTf::Owner::type_name(), {}},
    {S::RawDL::Owner::type_name(), {}},
    {S::Idf::Owner::type_name(), {}},
    {S::Constant::Owner::type_name(), {LT::DOUBLE}},
  };
  for (const auto& [name, params] : scorers) {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{name}};
    set.AddFunction(
      duckdb::ScalarFunction({LT::BIGINT}, LT::FLOAT, ScorerStubFn));
    if (!params.empty()) {
      duckdb::vector<duckdb::LogicalType> args{LT::BIGINT};
      args.insert(args.end(), params.begin(), params.end());
      set.AddFunction(
        duckdb::ScalarFunction(std::move(args), LT::FLOAT, ScorerStubFn));
    }
    loader.RegisterFunction(std::move(set));
  }
  duckdb::ScalarFunctionSet explain{duckdb::Identifier{kExplain}};
  explain.AddFunction(
    duckdb::ScalarFunction({LT::BIGINT}, LT::VARIANT(), ScorerStubFn));
  loader.RegisterFunction(std::move(explain));
  duckdb::ScalarFunctionSet explain_json{duckdb::Identifier{kExplainJson}};
  duckdb::ScalarFunction explain_json_function{
    {LT::VARIANT()}, LT::JSON(), ExplainJsonFunction};
  explain_json_function.SetFallible();
  explain_json.AddFunction(std::move(explain_json_function));
  loader.RegisterFunction(std::move(explain_json));
}

// ts_offsets(col [, limit]) -> INTEGER[] of interleaved start/end pairs.
// Inline form: stub body; iresearch_plan rewrites it into either a
// virtual search-scan column (stored offsets) or a real OffsetsScalarFn
// call (derived offsets). Standalone form: ts_offsets(dict, body, filter
// [, limit]) -- always runs OffsetsScalarFn against an in-memory
// mini-segment built per chunk.
void RegisterPositionFunctions(duckdb::ExtensionLoader& loader) {
  duckdb::ScalarFunctionSet set{duckdb::Identifier{kOffsets}};
  const auto list_int = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);

  auto add_inline = [&](duckdb::vector<duckdb::LogicalType> args) {
    duckdb::ScalarFunction fn{std::move(args), list_int, SearchStubFn};
    fn.SetInitStateCallback(InitOffsetsLocalState);
    set.AddFunction(std::move(fn));
  };
  add_inline({duckdb::LogicalType::ANY});
  add_inline({duckdb::LogicalType::ANY, duckdb::LogicalType::INTEGER});

  auto add_standalone = [&](duckdb::vector<duckdb::LogicalType> args) {
    duckdb::ScalarFunction fn{std::move(args), list_int, OffsetsScalarFn,
                              OffsetsStandaloneBind};
    fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
    fn.SetInitStateCallback(InitOffsetsLocalState);
    set.AddFunction(std::move(fn));
  };
  add_standalone({duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
                  MakeTSQueryType()});
  add_standalone({duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
                  MakeTSQueryType(), duckdb::LogicalType::INTEGER});

  loader.RegisterFunction(std::move(set));
}

// ST_* geo predicates. All are stubs at runtime -- the filter builder claims
// them at bind time and rewrites them into iresearch GeoFilter /
// GeoDistanceFilter calls. Field and centroid each accept VARCHAR
// (GeoJSON-text literal) or GEOMETRY('OGC:CRS84'); the catalog gates JSON-vs-
// GEOMETRY column types separately at CREATE INDEX time.
void RegisterGeoFunctions(duckdb::ExtensionLoader& loader) {
  // Pin GEOMETRY signatures to CRS84 so DuckDB's bind-time geo cast rules
  // apply: matching-CRS values pass through unchanged (CRS metadata
  // preserved), cross-CRS values are rejected, bare-GEOMETRY values
  // reinterpret to CRS84. Without the pin, the bind cast to bare GEOMETRY
  // would silently strip CRS metadata before the filter builder can
  // validate it.
  const duckdb::LogicalType geo_arg_types[] = {
    duckdb::LogicalType::VARCHAR, duckdb::LogicalType::GEOMETRY("OGC:CRS84")};

  // ST_Distance_Between(field, centroid, min_distance, max_distance,
  //                     [include_min, [include_max]]) -> bool
  //
  // field   : JSON column (GeoJSON) or GEOMETRY column.
  // centroid: JSON value (GeoJSON) or GEOMETRY value.
  //
  // Register all 4 type combinations for the (field, centroid) pair across
  // each arity so DuckDB resolves the call without implicit casts.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kGeoInRange}};
    for (const auto& field_t : geo_arg_types) {
      for (const auto& centroid_t : geo_arg_types) {
        set.AddFunction(duckdb::ScalarFunction(
          {field_t, centroid_t, duckdb::LogicalType::DOUBLE,
           duckdb::LogicalType::DOUBLE},
          duckdb::LogicalType::BOOLEAN, SearchStubFn));
        set.AddFunction(duckdb::ScalarFunction(
          {field_t, centroid_t, duckdb::LogicalType::DOUBLE,
           duckdb::LogicalType::DOUBLE, duckdb::LogicalType::BOOLEAN},
          duckdb::LogicalType::BOOLEAN, SearchStubFn));
        set.AddFunction(duckdb::ScalarFunction(
          {field_t, centroid_t, duckdb::LogicalType::DOUBLE,
           duckdb::LogicalType::DOUBLE, duckdb::LogicalType::BOOLEAN,
           duckdb::LogicalType::BOOLEAN},
          duckdb::LogicalType::BOOLEAN, SearchStubFn));
      }
    }
    loader.RegisterFunction(std::move(set));
  }

  // ST_Distance_Centroid(field, centroid) -> DOUBLE
  //
  // Returns the geodesic distance from the indexed value's centroid to the
  // centroid argument. Pseudo-function: outside an inverted-index scan it
  // throws via the stub. The filter builder recognizes
  // `ST_Distance_Centroid(...) OP <const>` and rewrites it into iresearch
  // GeoDistanceFilter range bounds.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kGeoDistance}};
    for (const auto& field_t : geo_arg_types) {
      for (const auto& centroid_t : geo_arg_types) {
        set.AddFunction(duckdb::ScalarFunction(
          {field_t, centroid_t}, duckdb::LogicalType::DOUBLE, SearchStubFn));
      }
    }
    loader.RegisterFunction(std::move(set));
  }

  // ST_Intersects(field, shape) -> bool    (commutative; either arg may be
  // the column reference. Builds an iresearch GeoFilter with type=Intersects.)
  // ST_Contains(field, shape)   -> bool    (indexed ⊇ shape, type=IsContained)
  // ST_Contains(shape, field)   -> bool    (shape ⊇ indexed, type=Contains)
  for (auto name : {kGeoIntersects, kGeoContains}) {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{name}};
    for (const auto& a : geo_arg_types) {
      for (const auto& b : geo_arg_types) {
        if (a.id() == duckdb::LogicalTypeId::GEOMETRY &&
            b.id() == duckdb::LogicalTypeId::GEOMETRY) {
          continue;
        }
        set.AddFunction(duckdb::ScalarFunction(
          {a, b}, duckdb::LogicalType::BOOLEAN, SearchStubFn));
      }
    }
    loader.RegisterFunction(std::move(set));
  }
}

}  // namespace

bool IsSearchStub(const duckdb::BoundFunctionExpression& call) {
  using Callback =
    void (*)(duckdb::DataChunk&, duckdb::ExpressionState&, duckdb::Vector&);
  const auto callback = call.Function().GetFunctionCallback();
  if (const auto* target = callback.target<Callback>();
      target && (*target == &SearchStubFn || *target == &ScorerStubFn)) {
    return true;
  }
  const auto tsquery = MakeTSQueryType();
  return call.GetReturnType() == tsquery ||
         absl::c_any_of(call.GetChildren(), [&](const auto& child) {
           return child->GetReturnType() == tsquery;
         });
}

duckdb::optional_ptr<catalog::TokenizerCatalogEntry> FindTokenizer(
  duckdb::ClientContext& context, const duckdb::RoleAccess& role,
  duckdb::optional_ptr<const duckdb::vector<duckdb::CatalogSearchEntry>>
    search_path,
  std::string_view name) {
  duckdb::CatalogEntryRetriever retriever{context, role};
  if (search_path) {
    retriever.ReplaceSearchPath(*search_path);
  }
  auto dict = retriever.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::TOKENIZER_ENTRY,
      duckdb::QualifiedName::Parse(
        name,
        duckdb::Settings::Get<duckdb::PreserveIdentifierCaseSetting>(context))},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!dict) {
    return nullptr;
  }
  return &dict->Cast<catalog::TokenizerCatalogEntry>();
}

catalog::Tokenizer::TokenizerWrapper AcquireTokenizer(
  duckdb::ClientContext& context, const duckdb::RoleAccess& role,
  duckdb::optional_ptr<const duckdb::vector<duckdb::CatalogSearchEntry>>
    search_path,
  std::string_view name, const duckdb::LogicalType& input) {
  const auto dict = FindTokenizer(context, role, search_path, name);
  if (!dict) {
    return {};
  }
  return irs::analysis::TokenizerPool::Acquire(dict->Bind(context, input),
                                               context);
}

duckdb::optional_ptr<catalog::TokenizerCatalogEntry> BindDictionary(
  duckdb::BindScalarFunctionInput& input, std::string_view name) {
  const duckdb::EntryLookupInfo lookup{
    duckdb::CatalogType::TOKENIZER_ENTRY,
    duckdb::QualifiedName::Parse(
      name, duckdb::Settings::Get<duckdb::PreserveIdentifierCaseSetting>(
              input.GetClientContext()))};
  auto entry =
    input.HasBinder()
      ? input.GetBinder().EntryRetriever().GetEntry(
          duckdb::AclMode::NoRights, lookup,
          duckdb::OnEntryNotFound::RETURN_NULL)
      : duckdb::CatalogEntryRetriever{input.GetClientContext()}.GetEntry(
          duckdb::AclMode::NoRights, lookup,
          duckdb::OnEntryNotFound::RETURN_NULL);
  if (!entry) {
    return nullptr;
  }
  return &entry->Cast<catalog::TokenizerCatalogEntry>();
}

void RegisterSearchFunctions(duckdb::DatabaseInstance& db) {
  duckdb::ExtensionLoader loader(db, "serenedb");
  RegisterScorerFunctions(loader);
  RegisterPositionFunctions(loader);
  RegisterGeoFunctions(loader);
  RegisterTsLexize(loader);
  RegisterMinHash(loader);
  RegisterTsHighlight(loader);
  RegisterTSQueryFunctions(loader);
  RegisterTsDictFunctions(loader);
  RegisterTokenizerFunctions(loader);
}

}  // namespace sdb::connector
