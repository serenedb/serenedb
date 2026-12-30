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

#include "iresearch/analysis/tokenizers/geo.hpp"

#include <cstring>
#include <memory>
#include <optional>
#include <utility>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace irs::analysis {
namespace {

bool IsText(duckdb::LogicalTypeId input) noexcept {
  return input == duckdb::LogicalTypeId::VARCHAR;
}

bool HoldsOnlyPoints(const duckdb::LogicalType& type) {
  const auto shape = duckdb::GeoType::IsGeo(type)
                       ? duckdb::GeoType::GetShape(type)
                       : std::nullopt;
  return shape && shape->type == duckdb::GeometryType::POINT;
}

geo::StoredCells::Space SpaceOf(duckdb::LogicalTypeId input) noexcept {
  return input == duckdb::LogicalTypeId::GEOMETRY
           ? geo::StoredCells::Space::Plane
           : geo::StoredCells::Space::Globe;
}

}  // namespace

GeoTokenizer::GeoTokenizer(const geo::CellOptions& cells,
                           duckdb::LogicalTypeId input,
                           geo::ShapeTextOptions text, bool stores_shapes)
  : _cells{cells, SpaceOf(input)}, _stores_shapes{stores_shapes} {
  if (IsText(input)) {
    _text.emplace(std::move(text));
  }
}

bool GeoTokenizer::IsGeoTokenizer(const Tokenizer& tokens) noexcept {
  return tokens.type() == irs::Type<GeoPointTokenizer>::id() ||
         tokens.type() == irs::Type<GeoJsonTokenizer>::id();
}

GeoTokenizer& GeoTokenizer::Cast(Tokenizer& tokens) noexcept {
  if (tokens.type() == irs::Type<GeoPointTokenizer>::id()) {
    return irs::utils::downCast<GeoPointTokenizer>(tokens);
  }
  SDB_ASSERT(tokens.type() == irs::Type<GeoJsonTokenizer>::id());
  return irs::utils::downCast<GeoJsonTokenizer>(tokens);
}

template<TokenLayout Layout, bool FromText>
bool GeoTokenizer::DoFill(duckdb::string_t value, TokenSink& sink) {
  const auto emit = [&](std::string_view term) {
    sink.Emit<Layout>(term.size(), [&](byte_type* mem) IRS_FORCE_INLINE {
      std::memcpy(mem, term.data(), term.size());
      return term.size();
    });
  };
  auto shape = value;
  if constexpr (FromText) {
    _heap.GetAllocator().Reset();
    const auto read = _text->Read(value.AsView(), _heap);
    if (!read) {
      if (sink.Rejects()) {
        return false;
      }
      emit(geo::StoredCells::kNoShapeTerm);
      return true;
    }
    shape = *read;
  }
  _cells.ForEachTerm(_cells.Read(geo::GeometryRow{shape}), emit);
  if (_stores_shapes) {
    sink.Store(shape.AsBytesView());
  }
  return true;
}

template class TypedTokenizer<GeoPointTokenizer>;
template class TypedTokenizer<GeoJsonTokenizer>;

irs::analysis::Tokenizer::ptr GeoPointTokenizer::Make(
  const Options& opts, const MakeContext& /*ctx*/) {
  opts.options.Validate("geo_point");
  if (opts.latitude.empty() != opts.longitude.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("geo_point: latitude and longitude must both be set or both "
              "empty"));
  }
  return std::make_unique<GeoPointTokenizer>(opts);
}

duckdb::LogicalTypeId GeoPointTokenizer::ResolveTermType(
  const Options& /*options*/, const duckdb::LogicalType& input) {
  if (!IsText(input.id())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(type_name(), ": takes JSON text, not ", input.ToString()),
      ERR_HINT(duckdb::GeoType::IsGeo(input)
                 ? "A column of shapes is indexed without a dictionary."
                 : ""));
  }
  return duckdb::LogicalTypeId::BLOB;
}

GeoPointTokenizer::GeoPointTokenizer(const Options& options)
  : TypedTokenizer{kTraits},
    GeoTokenizer{options.options.Cells(/*points_only=*/true),
                 duckdb::LogicalTypeId::VARCHAR,
                 {.format = geo::ShapeTextOptions::Format::Coordinates,
                  .part = geo::ShapeTextOptions::Part::Point,
                  .latitude = options.latitude,
                  .longitude = options.longitude},
                 /*stores_shapes=*/false} {
  SDB_ASSERT(options.latitude.empty() == options.longitude.empty());
}

irs::analysis::Tokenizer::ptr GeoJsonTokenizer::Make(const Options& opts,
                                                     const MakeContext& ctx) {
  opts.options.Validate("geo_json");
  return std::make_unique<GeoJsonTokenizer>(opts, ctx.input);
}

GeoJsonTokenizer::Options GeoJsonTokenizer::OptionsFor(
  const duckdb::LogicalType& shapes) {
  return {.type = HoldsOnlyPoints(shapes) ? Type::Point : Type::Shape};
}

duckdb::LogicalTypeId GeoJsonTokenizer::ResolveTermType(
  const Options& options, const duckdb::LogicalType& input) {
  if (!IsText(input.id()) && !duckdb::GeoType::IsGeo(input)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(type_name(), ": takes GeoJSON text, GEOMETRY or GEOGRAPHY, not ",
              input.ToString()));
  }
  const bool keeps_shapes =
    options.type == Type::Shape ||
    (options.type == Type::Point && HoldsOnlyPoints(input));
  if (!IsText(input.id()) &&
      (options.coding != Coding::Source || !keeps_shapes)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(type_name(),
                            ": the options type and coding are for GeoJSON, "
                            "not for ",
                            input.ToString()));
  }
  return duckdb::LogicalTypeId::BLOB;
}

GeoJsonTokenizer::GeoJsonTokenizer(const Options& options,
                                   duckdb::LogicalTypeId input)
  : TypedTokenizer{ResolveTraits(options)},
    GeoTokenizer{
      options.options.Cells(/*points_only=*/options.type != Type::Shape),
      input,
      {.part = options.type},
      options.coding != Coding::Source} {}

}  // namespace irs::analysis
