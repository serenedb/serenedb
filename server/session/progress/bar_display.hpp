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

namespace duckdb {

class ProgressBarDisplay {
 public:
  ProgressBarDisplay() {}
  virtual ~ProgressBarDisplay() = default;

 public:
  virtual void Update(double percentage) = 0;
  virtual void Finish() = 0;
};

}  // namespace duckdb
