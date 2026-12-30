#pragma once

#include <cstdlib>
#include <string_view>

namespace irs {

inline bool PartOff(std::string_view part) {
  const char* const off = std::getenv("OFF");
  std::string_view rest{off ? off : ""};
  while (!rest.empty()) {
    const auto end = rest.find(',');
    if (rest.substr(0, end) == part) {
      return true;
    }
    if (end == rest.npos) {
      break;
    }
    rest.remove_prefix(end + 1);
  }
  return false;
}

}  // namespace irs

#define PART_OFF(name)                            \
  ([] {                                           \
    static const bool kOff = irs::PartOff(name);  \
    return kOff;                                  \
  }())
