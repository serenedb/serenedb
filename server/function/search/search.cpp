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

#include "server/function/search/search.hpp"

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/search/scorers/options.hpp"
#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/execution/expression/state.hpp"
#include "server/execution/index_scan/score_explanation.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/search/minhash.hpp"
#include "server/function/search/tokenizer_functions.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/function/search/ts_highlight.hpp"
#include "server/function/search/ts_lexize.hpp"
#include "server/function/search/ts_offsets.hpp"
#include "server/function/search/ts_query.hpp"
#include "server/function/search/ts_query_codec.hpp"
#include "server/function/set.hpp"
#include "server/optimizer/pass.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/visitor.hpp"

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
    irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
      .Function()
      .GetName();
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
void RegisterTsDictStub(duckdb::BuiltinFunctions& loader, std::string_view name,
                        const duckdb::LogicalType& ret) {
  duckdb::AggregateFunction fn(
    duckdb::Identifier{name}, {duckdb::LogicalType::ANY}, ret,
    TsDictStub<Tag>::StateSize, TsDictStub<Tag>::Init, TsDictStub<Tag>::Update,
    TsDictStub<Tag>::Combine, TsDictStub<Tag>::Finalize,
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING);
  loader.AddFunction(std::move(fn));
}

void RegisterTsDictFunctions(duckdb::BuiltinFunctions& loader) {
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

void RegisterScorerFunctions(duckdb::BuiltinFunctions& loader) {
  using S = irs::ScorerOptions;
  using LT = duckdb::LogicalType;
  struct Scorer {
    std::string_view name;
    std::vector<duckdb::LogicalType> params;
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
      std::vector<duckdb::LogicalType> args{LT::BIGINT};
      args.insert(args.end(), params.begin(), params.end());
      set.AddFunction(
        duckdb::ScalarFunction(std::move(args), LT::FLOAT, ScorerStubFn));
    }
    loader.AddFunction(std::move(set));
  }
  duckdb::ScalarFunctionSet explain{duckdb::Identifier{kExplain}};
  explain.AddFunction(
    duckdb::ScalarFunction({LT::BIGINT}, LT::VARIANT(), ScorerStubFn));
  loader.AddFunction(std::move(explain));
  duckdb::ScalarFunctionSet explain_json{duckdb::Identifier{kExplainJson}};
  explain_json.AddFunction(
    duckdb::ScalarFunction({LT::VARIANT()}, LT::JSON(), ExplainJsonFunction));
  loader.AddFunction(std::move(explain_json));
}

// ts_offsets(col [, limit]) -> INTEGER[] of interleaved start/end pairs.
// Inline form: stub body; iresearch_plan rewrites it into either a
// virtual search-scan column (stored offsets) or a real OffsetsScalarFn
// call (derived offsets). Standalone form: ts_offsets(dict, body, filter
// [, limit]) -- always runs OffsetsScalarFn against an in-memory
// mini-segment built per chunk.
void RegisterPositionFunctions(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunctionSet set{duckdb::Identifier{kOffsets}};
  const auto list_int = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);

  auto add_inline = [&](std::vector<duckdb::LogicalType> args) {
    duckdb::ScalarFunction fn{std::move(args), list_int, SearchStubFn};
    fn.SetInitStateCallback(InitOffsetsLocalState);
    set.AddFunction(std::move(fn));
  };
  add_inline({duckdb::LogicalType::ANY});
  add_inline({duckdb::LogicalType::ANY, duckdb::LogicalType::INTEGER});

  auto add_standalone = [&](std::vector<duckdb::LogicalType> args) {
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

  loader.AddFunction(std::move(set));
}

// ST_* geo predicates. All are stubs at runtime -- the filter builder claims
// them at bind time and rewrites them into iresearch GeoFilter /
// GeoDistanceFilter calls. Field and centroid each accept VARCHAR
// (GeoJSON-text literal) or GEOMETRY('OGC:CRS84'); the catalog gates JSON-vs-
// GEOMETRY column types separately at CREATE INDEX time.
void RegisterGeoFunctions(duckdb::BuiltinFunctions& loader) {
  // Pin GEOMETRY signatures to CRS84 so DuckDB's bind-time geo cast rules
  // apply: matching-CRS values pass through unchanged (CRS metadata
  // preserved), cross-CRS values throw BinderException, bare-GEOMETRY values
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
    loader.AddFunction(std::move(set));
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
    loader.AddFunction(std::move(set));
  }

  // ST_Intersects(field, shape) -> bool    (commutative; either arg may be
  // the column reference. Builds an iresearch GeoFilter with type=Intersects.)
  // ST_Contains(field, shape)   -> bool    (indexed ⊇ shape, type=IsContained)
  // ST_Contains(shape, field)   -> bool    (shape ⊇ indexed, type=Contains)
  //
  // Only a JSON argument makes a call one of these: any other text is a shape.
  const auto json = duckdb::LogicalType::JSON();
  for (auto name : {kGeoIntersects, kGeoContains}) {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{name}};
    const auto add = [&](const duckdb::LogicalType& a,
                         const duckdb::LogicalType& b) {
      duckdb::ScalarFunction function({a, b}, duckdb::LogicalType::BOOLEAN,
                                      SearchStubFn);
      function.GetSignature().SetTypeScoped();
      set.AddFunction(std::move(function));
    };
    add(json, json);
    for (const auto& other : geo_arg_types) {
      add(json, other);
      add(other, json);
    }
    loader.AddFunction(std::move(set));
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

const catalog::Object* FindDictionary(duckdb::ClientContext& context,
                                      const catalog::RunScope* scope,
                                      std::string_view name) {
  const auto parsed = duckdb::QualifiedName::Parse(name);
  return catalog::RunLookup(context, scope)
    .Find(catalog::NameSet::Dictionaries, {.name = parsed});
}

irs::analysis::TokenizerPool::Lease AcquireTokenizer(
  duckdb::ClientContext& context, const catalog::RunScope* scope,
  std::string_view name, const duckdb::LogicalType& input) {
  const auto* dictionary = FindDictionary(context, scope, name);
  if (!dictionary) {
    return {};
  }
  return irs::analysis::TokenizerPool::Acquire(
    pg::PoolOf(context, *dictionary, input), context);
}

const catalog::Object* BindDictionary(duckdb::BindScalarFunctionInput& input,
                                      std::string_view name) {
  return input.HasBinder()
           ? input.GetBinder().FindNamed(catalog::NameSet::Dictionaries, name,
                                         catalog::AclMode::NoRights)
           : FindDictionary(input.GetClientContext(), nullptr, name);
}

void RegisterSearchFunctions(duckdb::BuiltinFunctions& loader) {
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
