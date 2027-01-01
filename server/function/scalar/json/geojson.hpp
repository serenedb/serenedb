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

#pragma once

#include "iresearch/utils/json/path.hpp"

namespace duckdb {

class Vector;

//! Conversion between the core GEOMETRY type (little-endian ISO WKB) and
//! GeoJSON geometry fragments. GeoJSON has no M dimension, so M is dropped when
//! writing and never produced when reading. Any "crs" or "bbox" members are
//! ignored: geometries are assumed to already be in the intended CRS.
struct JSONGeometry {
  static void ToGeoJSON(const string_t& geometry, JSONStringWriter& writer);
  //! Convert a GeoJSON geometry object to a GEOMETRY value stored in
  //! result_vector's string heap. Returns false and sets error if val is not a
  //! well-formed GeoJSON geometry.
  static bool FromGeoJSON(const JSONNode* val, string_t& result,
                          Vector& result_vector, std::string& error);
  //! Whether val looks like a GeoJSON geometry fragment. Strict: "type" must be
  //! a string holding one of the seven GeoJSON geometry names, with a matching
  //! "coordinates" (or "geometries") array.
  static bool IsGeoJSONGeometry(const JSONNode* val);
};

}  // namespace duckdb
