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

#include <absl/strings/str_cat.h>

#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/pragma_function.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/parallel/async_result.hpp"
#include "iresearch/tpch/tpc_tables.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

template<typename Benchmark>
class TpcFunctions final {
 public:
  static void Register(BuiltinFunctions& loader) {
    TableFunction generator{Benchmark::kGenerator, {}, Generate, Bind, Start};
    generator.GetSignature().WithTypedKwargs(
      "options", [](TypedKwargs& options) {
        options.Add("sf", LogicalType::DOUBLE)
          .Add("overwrite", LogicalType::BOOLEAN)
          .Add("catalog", LogicalType::VARCHAR)
          .Add("schema", LogicalType::VARCHAR)
          .Add("suffix", LogicalType::VARCHAR)
          .Add("children", LogicalType::UINTEGER)
          .Add("step", LogicalType::UINTEGER);
        if constexpr (Benchmark::kHasKeys) {
          options.Add("keys", LogicalType::BOOLEAN);
        }
      });
    generator.call_return_type = StatementReturnType::NOTHING;
    generator.table_scan_progress = Progress;
    generator.cardinality = [](ClientContext&, const FunctionData*) {
      return std::make_unique<NodeStatistics>(1000);
    };
    generator.required_capability = RoleCapability::Superuser;
    loader.AddFunction(std::move(generator));

    loader.AddFunction(PragmaFunction{
      Benchmark::kName,
      QueryOfPragma,
      FunctionSignature()
        .AddPositionalOnly("query_nr", LogicalType::BIGINT)
        .WithTypedKwargs("options", AddScale),
    });

    const auto queries = absl::StrCat(Benchmark::kName, "_queries");
    TableFunctionSet query_functions{queries};
    for (auto& signature :
         {FunctionSignature(), FunctionSignature().AddPositionalOnly(
                                 "scale_factor", LogicalType::DOUBLE)}) {
      auto function = ListingFunction<kQueryColumns, ListQueries, BindScale>(
        queries, signature);
      function.GetSignature().WithTypedKwargs("options", AddScale);
      query_functions.AddFunction(std::move(function));
    }
    loader.AddFunction(std::move(query_functions));

    loader.AddFunction(ListingFunction<kAnswerColumns, ListAnswers>(
      absl::StrCat(Benchmark::kName, "_answers")));
  }

 private:
  struct GenerateData final : TableFunctionData {
    TpcOptions options;
  };

  struct GenerateState final : GlobalTableFunctionState {
    std::unique_ptr<TpcGenerator> generator;
    std::atomic<const TpcGenerator*> started = nullptr;
    bool finished = false;
  };

  struct ScaleData final : TableFunctionData {
    std::optional<double> sf;
  };

  struct Query {
    int32_t number = 0;
    std::string text;
  };

  struct Answer {
    int32_t number = 0;
    double sf = 0;
    std::string_view text;
  };

  struct Yield final : AsyncTask {
    void Execute() final {}
  };

  static constexpr std::tuple kQueryColumns{
    Col{"query_nr", &Query::number},
    Col{"query", &Query::text},
  };
  static constexpr std::tuple kAnswerColumns{
    Col{"query_nr", &Answer::number},
    Col{"scale_factor", &Answer::sf},
    Col{"answer", &Answer::text},
  };

  static void AddScale(TypedKwargs& options) {
    options.Add("sf", LogicalType::DOUBLE);
  }

  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    auto data = std::make_unique<GenerateData>();
    data->options = BindTpcOptions(context, input);
    BindSuccess(context, input, return_types, names);
    return data;
  }

  static std::unique_ptr<GlobalTableFunctionState> Start(
    ClientContext&, TableFunctionInitInput&) {
    return std::make_unique<GenerateState>();
  }

  static void Generate(ClientContext& context, TableFunctionInput& input,
                       DataChunk&) {
    auto& state = downCast<GenerateState>(*input.global_state);
    if (!state.generator) {
      state.generator = Benchmark::Start(
        context, downCast<GenerateData>(*input.bind_data).options);
      state.started.store(state.generator.get(), std::memory_order_release);
    }
    while (!state.finished) {
      state.finished = state.generator->GenerateNext();
      if (!state.finished && state.generator->CanYield() &&
          input.results_execution_mode ==
            AsyncResultsExecutionMode::TASK_EXECUTOR) {
        std::vector<std::unique_ptr<AsyncTask>> tasks;
        tasks.push_back(std::make_unique<Yield>());
        input.async_result = AsyncResult{std::move(tasks)};
        return;
      }
    }
    input.async_result = AsyncResultType::FINISHED;
  }

  static double Progress(ClientContext&, const FunctionData*,
                         const GlobalTableFunctionState* state) {
    const auto* generator = state
                              ? downCast<GenerateState>(*state).started.load(
                                  std::memory_order_acquire)
                              : nullptr;
    return generator ? generator->Progress() : 0.0;
  }

  static std::unique_ptr<FunctionData> BindScale(
    ClientContext&, TableFunctionBindInput& input) {
    auto data = std::make_unique<ScaleData>();
    const Value* sf = input.inputs.empty() ? nullptr : &input.inputs.front();
    if (const auto named = input.named_parameters.find("sf");
        named != input.named_parameters.end()) {
      if (sf) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(Benchmark::kName,
                  "_queries: the scale factor can be given as a positional "
                  "argument or as \"sf\", not both"));
      }
      sf = &named->second;
    }
    if (!sf) {
      return data;
    }
    if (sf->IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG(Benchmark::kName, "_queries: cannot use NULL as scale factor"));
    }
    data->sf = sf->GetValue<double>();
    return data;
  }

  static ListedRows<Query> ListQueries(ClientContext&,
                                       TableFunctionInitInput& input) {
    const auto& sf = downCast<ScaleData>(*input.bind_data).sf;
    std::vector<Query> queries;
    queries.reserve(Benchmark::kQueries);
    for (int32_t number = 1; number <= Benchmark::kQueries; ++number) {
      queries.push_back({number, Benchmark::Query(number, sf)});
    }
    return queries;
  }

  static ListedRows<Answer> ListAnswers(ClientContext&,
                                        TableFunctionInitInput&) {
    std::vector<Answer> answers;
    answers.reserve(Benchmark::kQueries * std::size(Benchmark::kScales));
    for (const auto sf : Benchmark::kScales) {
      for (int32_t number = 1; number <= Benchmark::kQueries; ++number) {
        answers.push_back({number, sf, Benchmark::Answer(number, sf)});
      }
    }
    return answers;
  }

  static std::string QueryOfPragma(ClientContext&,
                                   const FunctionParameters& parameters) {
    const auto& number = parameters.values.front();
    if (number.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Cannot use NULL as argument for the ",
                              Benchmark::kTitle, " query number"));
    }
    std::optional<double> sf;
    if (const auto named = parameters.named_parameters.find("sf");
        named != parameters.named_parameters.end()) {
      if (named->second.IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("Cannot use NULL as scale factor for the ",
                                Benchmark::kTitle, " query"));
      }
      sf = named->second.GetValue<double>();
    }
    return Benchmark::Query(number.GetValue<int32_t>(), sf);
  }
};

}  // namespace duckdb
