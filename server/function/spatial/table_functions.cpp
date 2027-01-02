////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <functional>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/spatial/geometry/bbox.hpp"
#include "server/function/spatial/register.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/util/function_builder.hpp"

namespace duckdb {
namespace {

// ######################################################################################################################
//  Table Functions
// ######################################################################################################################

//======================================================================================================================
// ST_GeneratePoints
//======================================================================================================================

struct ST_GeneratePoints {
  //------------------------------------------------------------------------------------------------------------------
  // Bind
  //------------------------------------------------------------------------------------------------------------------
  struct GeneratePointsBindData final : TableFunctionData {
    idx_t count = 0;
    int64_t seed = -1;
    Box2D<double> bbox;
  };

  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    auto result = std::make_unique<GeneratePointsBindData>();

    return_types.push_back(GeoTypes::POINT_2D());
    names.emplace_back("point");

    if (absl::c_any_of(input.inputs, std::mem_fn(&Value::IsNull))) {
      return std::move(result);
    }

    // Extract the bounding box
    const auto& box_value = input.inputs[0];
    auto& box_components = StructValue::GetChildren(box_value);
    if (absl::c_any_of(box_components, std::mem_fn(&Value::IsNull))) {
      return std::move(result);
    }
    result->bbox.min.x = box_components[0].GetValue<double>();
    result->bbox.min.y = box_components[1].GetValue<double>();
    result->bbox.max.x = box_components[2].GetValue<double>();
    result->bbox.max.y = box_components[3].GetValue<double>();

    // Extract the count
    const auto& count_value = input.inputs[1];
    const auto count = count_value.GetValue<int64_t>();
    if (count < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Count must be a non-negative integer"));
    }
    result->count = UnsafeNumericCast<idx_t>(count);

    // Extract the seed (optional)
    if (input.inputs.size() == 3) {
      result->seed = input.inputs[2].GetValue<int64_t>();
    }

    return std::move(result);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Init
  //------------------------------------------------------------------------------------------------------------------
  struct GeneratePointsState final : GlobalTableFunctionState {
    RandomEngine rng;
    idx_t current_idx{0};

    explicit GeneratePointsState(const int64_t seed) : rng(seed) {}
  };

  static std::unique_ptr<GlobalTableFunctionState> Init(
    ClientContext& context, TableFunctionInitInput& input) {
    auto& bind_data = downCast<GeneratePointsBindData>(*input.bind_data);
    auto result = std::make_unique<GeneratePointsState>(bind_data.seed);
    return std::move(result);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(ClientContext& context, TableFunctionInput& data_p,
                      DataChunk& output) {
    auto& bind_data = downCast<GeneratePointsBindData>(*data_p.bind_data);
    auto& state = downCast<GeneratePointsState>(*data_p.global_state);

    auto& point_vec = StructVector::GetEntries(output.data[0]);
    auto x_data = FlatVector::GetDataMutable<double>(point_vec[0]);
    auto y_data = FlatVector::GetDataMutable<double>(point_vec[1]);

    const auto between = [&](const double from, const double to) {
      return from + state.rng.NextRandom32() * (to - from);
    };
    const auto& box = bind_data.bbox;
    const auto chunk_size = std::min<idx_t>(
      STANDARD_VECTOR_SIZE, bind_data.count - state.current_idx);
    for (idx_t i = 0; i < chunk_size; i++) {
      x_data[i] = between(box.min.x, box.max.x);
      y_data[i] = between(box.min.y, box.max.y);

      state.current_idx++;
    }
    FlatVector::SetSize(output.data[0], count_t(chunk_size));
    output.SetCardinalityUnsafe(chunk_size);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Cardinality
  //------------------------------------------------------------------------------------------------------------------
  static std::unique_ptr<NodeStatistics> Cardinality(
    ClientContext& context, const FunctionData* bind_data_p) {
    auto& bind_data = downCast<GeneratePointsBindData>(*bind_data_p);
    return std::make_unique<NodeStatistics>(bind_data.count, bind_data.count);
  }

  //------------------------------------------------------------------------------------------------------------------
  // DOCUMENTATION
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Generates a set of random points within the specified bounding box.

		Takes a bounding box (min_x, min_y, max_x, max_y), a count of points to generate, and optionally a seed for the random number generator.
	)";
  static constexpr auto EXAMPLE =
    "SELECT * FROM ST_GeneratePoints({min_x: 0, min_y:0, max_x:10, "
    "max_y:10}::BOX_2D, 5, 42);";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    // TODO: Dont overload, make seed named parameter instead
    TableFunctionSet set("ST_GeneratePoints");

    FunctionSignature without_seed;
    without_seed.AddParameter("box", GeoTypes::BOX_2D())
      .AddParameter("count", LogicalType::BIGINT);

    FunctionSignature with_seed;
    with_seed.AddParameter("box", GeoTypes::BOX_2D())
      .AddParameter("count", LogicalType::BIGINT)
      .AddParameter("seed", LogicalType::BIGINT);

    // Overload without seed
    TableFunction generate_points("ST_GeneratePoints", std::move(without_seed),
                                  Execute, Bind, Init);
    generate_points.cardinality = Cardinality;
    set.AddFunction(generate_points);

    // Overload with seed
    TableFunction generate_points_seeded(
      "ST_GeneratePoints", std::move(with_seed), Execute, Bind, Init);
    generate_points_seeded.cardinality = Cardinality;
    set.AddFunction(generate_points_seeded);
    FunctionBuilder::RegisterTable(loader, std::move(set), DESCRIPTION,
                                   EXAMPLE);
  }
};

}  // namespace

// ######################################################################################################################
//  Register
// ######################################################################################################################
void RegisterSpatialTableFunctions(BuiltinFunctions& loader) {
  ST_GeneratePoints::Register(loader);
}

}  // namespace duckdb
