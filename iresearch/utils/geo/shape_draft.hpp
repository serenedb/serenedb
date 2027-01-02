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
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/columns.hpp"

namespace irs::geo {

class ShapeDraft {
 public:
  void Clear() noexcept {
    _steps.clear();
    _open.clear();
    _vertices.Clear();
    _run = 0;
  }

  void Begin(duckdb::GeometryType type) {
    if (!_open.empty()) {
      ++_steps[_open.back()].count;
    }
    _open.push_back(static_cast<uint32_t>(_steps.size()));
    _steps.push_back({.count = 0, .type = type, .move = Move::Begin});
  }

  void Add(const Columns::Values& vertex) { _vertices.Add(vertex); }

  Columns& Vertices() noexcept { return _vertices; }
  duckdb::idx_t RunStart() const noexcept { return _run; }
  duckdb::idx_t RunSize() const noexcept { return _vertices.size() - _run; }

  void EndRun() {
    const auto size = static_cast<uint32_t>(RunSize());
    auto& shape = _steps[_open.back()];
    shape.count += shape.type == duckdb::GeometryType::MULTIPOINT ? size : 1;
    _steps.push_back({.count = size,
                      .type = duckdb::GeometryType::INVALID,
                      .move = Move::Run});
    _run = _vertices.size();
  }

  void End() {
    _steps.push_back(
      {.count = 0, .type = duckdb::GeometryType::INVALID, .move = Move::End});
    _open.pop_back();
  }

  void SetAxes(duckdb::VertexType axes) noexcept { _axes = axes; }

  template<typename Sink>
  void Read(Sink&& sink) const {
    SDB_ASSERT(_open.empty());
    const auto vertices = _vertices.View();
    duckdb::idx_t first = 0;
    for (const auto& step : _steps) {
      switch (step.move) {
        case Move::Begin:
          sink.Begin(duckdb::GeometryShape{step.type, _axes}, step.count);
          break;
        case Move::Run:
          sink.Part(Slice(vertices, first, step.count));
          first += step.count;
          break;
        case Move::End:
          sink.End();
      }
    }
  }

 private:
  enum class Move : uint8_t {
    Begin,
    Run,
    End,
  };

  struct Step {
    uint32_t count;
    duckdb::GeometryType type;
    Move move;
  };

  std::vector<Step> _steps;
  std::vector<uint32_t> _open;
  Columns _vertices;
  duckdb::idx_t _run = 0;
  duckdb::VertexType _axes = duckdb::VertexType::XY;
};

}  // namespace irs::geo
