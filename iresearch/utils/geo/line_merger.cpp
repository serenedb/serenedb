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
  _ends.Clear(size_t{2} * count);
  _after.assign(size_t{2} * count, kNone);
  _used.assign(count, 0);
  for (uint32_t at = 0; at != count; ++at) {
    const auto& line = lines.Lines()[at];
    _ends.Add({lines.At(line.first), lines.At(line.first + 1), 2 * at});
    _ends.Add({lines.At(line.Last()), lines.At(line.Last() - 1), 2 * at + 1});
  }
  _ends.SortByPlace();
  _ends.ForEachNode([&](std::span<Spoke> ends) {
    if (ends.size() == 2 &&
        (!is_directed || ends[0].half % 2 != ends[1].half % 2)) {
      _after[ends[0].half ^ 1] = ends[1].half;
      _after[ends[1].half ^ 1] = ends[0].half;
    }
    return true;
  });
  const auto is_used = [&](const Spoke& end) {
    return _used[end.half / 2] != 0;
  };
  for (const bool are_loops : {false, true}) {
    _ends.ForEachNode([&](std::span<Spoke> ends) {
      const bool is_passed = _after[ends[0].half ^ 1] != kNone;
      if ((!are_loops && is_passed) || absl::c_all_of(ends, is_used)) {
        return true;
      }
      SortByAngle(ends);
      for (const auto& end : ends) {
        if (!is_used(end)) {
          Walk(lines, end.half, merged);
        }
      }
      return true;
    });
  }
}

}  // namespace irs::geo
