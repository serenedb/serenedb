////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/line_merger.hpp"

#include <absl/algorithm/container.h>

#include <span>

namespace irs::geo {

void LineMerger::Walk(const LineSet& lines, uint32_t start, LineSet& merged) {
  int32_t forward = 0;
  auto half = start;
  do {
    _used[half / 2] = 1;
    const auto& line = lines.Lines()[half / 2];
    const bool is_forward = half % 2 == 0;
    forward += is_forward ? 1 : -1;
    for (uint32_t at = 0; at != line.size; ++at) {
      const auto vertex = is_forward ? line.first + at : line.Last() - at;
      merged.AddUnlessRepeated(lines.At(vertex), lines.ZAt(vertex));
    }
    half = _after[half];
  } while (half != kNone && half != start);
  if (forward < 0) {
    merged.ReverseOpen();
  }
  merged.Close({});
}

void LineMerger::Merge(const LineSet& lines, bool is_directed,
                       LineSet& merged) {
  const auto count = static_cast<uint32_t>(lines.Lines().size());
  _ends.clear();
  _after.assign(size_t{2} * count, kNone);
  _used.assign(count, 0);
  for (uint32_t at = 0; at != count; ++at) {
    const auto& line = lines.Lines()[at];
    _ends.push_back({lines.At(line.first), lines.At(line.first + 1), 2 * at});
    _ends.push_back(
      {lines.At(line.Last()), lines.At(line.Last() - 1), 2 * at + 1});
  }
  absl::c_sort(_ends, [](const End& left, const End& right) {
    if (left.at != right.at) {
      return left.at < right.at;
    }
    const auto order = CompareAngles(left.at, left.toward, right.toward);
    return order != 0 ? order < 0 : left.half < right.half;
  });
  const auto for_each_node = [&](auto&& on_node) {
    for (size_t at = 0; at != _ends.size();) {
      auto end = at + 1;
      while (end != _ends.size() && _ends[end].at == _ends[at].at) {
        ++end;
      }
      on_node(std::span<const End>{_ends}.subspan(at, end - at));
      at = end;
    }
  };
  for_each_node([&](std::span<const End> ends) {
    if (ends.size() == 2 &&
        (!is_directed || ends[0].half % 2 != ends[1].half % 2)) {
      _after[ends[0].half ^ 1] = ends[1].half;
      _after[ends[1].half ^ 1] = ends[0].half;
    }
  });
  for (const bool are_loops : {false, true}) {
    for_each_node([&](std::span<const End> ends) {
      if (!are_loops && _after[ends[0].half ^ 1] != kNone) {
        return;
      }
      for (const auto& end : ends) {
        if (_used[end.half / 2] == 0) {
          Walk(lines, end.half, merged);
        }
      }
    });
  }
}

}  // namespace irs::geo
