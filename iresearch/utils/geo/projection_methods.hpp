////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 1995-2003 Gerald Evenden
/// Copyright 2000-2026 Frank Warmerdam, Even Rouault and the authors of PROJ
///
/// Ported from PROJ, licensed under the MIT License, the text of which is in
/// resources/licenses/proj/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

#include "iresearch/utils/geo/projection_spec.hpp"

namespace irs::geo {

struct ProjectionMethod {
  static const ProjectionMethod* Find(uint16_t code) noexcept;
  static std::span<const ProjectionMethod> All() noexcept;

  uint16_t code;
  ProjectionSpec::Kind kind;
  std::string_view wkt1;
  std::string_view proj;
  std::string_view extra;
};

std::string_view FlawOf(const ProjectionSpec& spec) noexcept;

class ProjectionParameters {
 public:
  static constexpr size_t kMost = 10;

  enum class Kind : uint8_t {
    Angle,
    Length,
    Scale,
  };

  static Kind KindOf(uint16_t code) noexcept;

  void Set(uint16_t code, double value, double degrees, double metres) noexcept;

  std::optional<ProjectionSpec> Spec(uint16_t method,
                                     const Datum& datum) const noexcept;

 private:
  struct Parameter {
    uint16_t code;
    double value;
  };

  template<uint16_t... Codes>
  std::optional<double> Find() const noexcept {
    for (const auto& [code, value] : std::span{_parameters}.first(_count)) {
      if (((code == Codes) || ...)) {
        return value;
      }
    }
    return std::nullopt;
  }

  template<uint16_t... Codes>
  double Get(double otherwise = 0) const noexcept {
    return Find<Codes...>().value_or(otherwise);
  }

  std::array<Parameter, kMost> _parameters;
  size_t _count = 0;
};

}  // namespace irs::geo
