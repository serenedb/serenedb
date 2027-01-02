////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>

#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

template<typename At>
bool IsCounterClockwise(uint32_t vertices, At&& at) {
  if (vertices < 4) {
    return false;
  }
  const auto count = vertices - 1;
  uint32_t top = 0;
  for (uint32_t vertex = 1; vertex <= count; ++vertex) {
    const auto y = at(vertex).y;
    if (y > at(vertex - 1).y && y >= at(top).y) {
      top = vertex;
    }
  }
  if (top == 0) {
    return false;
  }
  auto down = top;
  do {
    down = (down + 1) % count;
  } while (down != top && at(down).y == at(top).y);
  const Point rise_from = at(top - 1);
  const Point rise_to = at(top);
  const Point fall_from = at(down > 0 ? down - 1 : count - 1);
  const Point fall_to = at(down);
  if (rise_to != fall_from) {
    return fall_from.x < rise_to.x;
  }
  return rise_from != rise_to && fall_to != rise_to && rise_from != fall_to &&
         Side(rise_from, rise_to, fall_to) > 0;
}

}  // namespace irs::geo
