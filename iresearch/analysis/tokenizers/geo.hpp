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

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/shape_text_reader.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"

namespace irs::analysis {

class GeoTokenizer : private util::Noncopyable {
 public:
  static bool IsGeoTokenizer(const Tokenizer& tokens) noexcept;

  static GeoTokenizer& Cast(Tokenizer& tokens) noexcept;
  static const GeoTokenizer& Cast(const Tokenizer& tokens) noexcept {
    return Cast(const_cast<Tokenizer&>(tokens));
  }

  const geo::CellOptions& Cells() const noexcept { return _cells.Options(); }
  const geo::ShapeTextOptions* Text() const noexcept {
    return _text ? &_text->Options() : nullptr;
  }
  bool StoresShapes() const noexcept { return _stores_shapes; }

  auto PrepareBatch(BlockTraits) const { return std::tuple{_text.has_value()}; }

  template<TokenLayout Layout, bool FromText>
  bool DoFill(duckdb::string_t value, TokenSink& sink);

 protected:
  GeoTokenizer(const geo::CellOptions& cells, duckdb::LogicalTypeId input,
               geo::ShapeTextOptions text, bool stores_shapes);
  ~GeoTokenizer() = default;

  size_t ScratchMemoryUsage() const noexcept {
    return _heap.AllocationSize() + _cells.MemoryUsage();
  }

 private:
  geo::StoredCells _cells;
  std::optional<geo::ShapeTextReader> _text;
  duckdb::StringHeap _heap;
  bool _stores_shapes;
};

class GeoPointTokenizer final : public TypedTokenizer<GeoPointTokenizer>,
                                public GeoTokenizer {
 public:
  struct Options {
    using Owner = GeoPointTokenizer;
    irs::geo::GeoOptions options;
    std::vector<std::string> latitude;
    std::vector<std::string> longitude;
  };
  static constexpr TokenTraits kTraits{};
  static analysis::Tokenizer::ptr Make(const Options& opts,
                                       const MakeContext& ctx);

  static duckdb::LogicalTypeId ResolveTermType(
    const Options& options, const duckdb::LogicalType& input);

  static constexpr std::string_view type_name() noexcept {
    return "encode_geopoint";
  }

  explicit GeoPointTokenizer(const Options& options);

  using GeoTokenizer::PrepareBatch;

  size_t MemoryUsage() const noexcept final { return ScratchMemoryUsage(); }
};

class GeoJsonTokenizer final : public TypedTokenizer<GeoJsonTokenizer>,
                               public GeoTokenizer {
 public:
  using Type = geo::ShapeTextOptions::Part;

  enum class Coding : uint8_t {
    Source = 5,
    Wkb = 6,
  };

  struct Options {
    using Owner = GeoJsonTokenizer;
    irs::geo::GeoOptions options;
    Type type{Type::Shape};
    Coding coding{Coding::Source};
  };
  static analysis::Tokenizer::ptr Make(const Options& opts,
                                       const MakeContext& ctx);

  static duckdb::LogicalTypeId ResolveTermType(
    const Options& options, const duckdb::LogicalType& input);

  static Options OptionsFor(const duckdb::LogicalType& shapes);

  static TokenTraits ResolveTraits(const Options& opts) noexcept {
    return {.store = opts.coding != Coding::Source};
  }

  static constexpr std::string_view type_name() noexcept {
    return "encode_geojson";
  }

  explicit GeoJsonTokenizer(
    const Options& options,
    duckdb::LogicalTypeId input = duckdb::LogicalTypeId::VARCHAR);

  using GeoTokenizer::PrepareBatch;

  size_t MemoryUsage() const noexcept final { return ScratchMemoryUsage(); }
};

extern template class TypedTokenizer<GeoPointTokenizer>;
extern template class TypedTokenizer<GeoJsonTokenizer>;

}  // namespace irs::analysis
