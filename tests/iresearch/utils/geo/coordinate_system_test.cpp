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

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/coordinate_system_reader.hpp"
#include "iresearch/utils/geo/projection.hpp"
#include "iresearch/utils/geo/wkt_tree.hpp"

namespace {

using irs::geo::CoordinateSystem;
using irs::geo::ProjectionSpec;
using irs::geo::ReadCoordinateSystem;

uint32_t SridOf(std::string_view text) {
  const auto written = ReadCoordinateSystem(text);
  const auto known = written ? written->Identify() : std::nullopt;
  return known ? known->Srid() : 0;
}

std::string ProblemOf(std::string_view text) {
  const auto written = ReadCoordinateSystem(text);
  if (!written) {
    return written.error();
  }
  return written->spec ? std::string{} : written->spec.error();
}

std::string WithoutIdentifiers(std::string text) {
  struct Shape {
    std::string_view start;
    char end;
  };
  for (const auto& [start, end] : {
         Shape{",ID[", ']'},
         Shape{",AUTHORITY[", ']'},
         Shape{",\"id\":{", '}'},
       }) {
    while (true) {
      const auto at = text.find(start);
      if (at == std::string::npos) {
        break;
      }
      text.erase(at, text.find(end, at) + 1 - at);
    }
  }
  return text;
}

constexpr std::string_view kEsriWgs84 =
  R"(GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",)"
  R"(SPHEROID["WGS_1984",6378137.0,298.257223563]],PRIMEM["Greenwich",0.0],)"
  R"(UNIT["Degree",0.0174532925199433]])";

std::string OnWgs84(std::string_view name, std::string_view rest) {
  std::string text{R"(PROJCS[")"};
  text += name;
  text += R"(",)";
  text += kEsriWgs84;
  text += ',';
  text += rest;
  return text + ']';
}

}  // namespace

TEST(CoordinateSystemReaderTest, EsriDefinitionsAreFoundInTheTable) {
  EXPECT_EQ(SridOf(kEsriWgs84), 4326);
  EXPECT_EQ(
    SridOf(OnWgs84(
      "WGS_1984_UTM_Zone_33N",
      R"(PROJECTION["Transverse_Mercator"],PARAMETER["False_Easting",500000.0],)"
      R"(PARAMETER["False_Northing",0.0],PARAMETER["Central_Meridian",15.0],)"
      R"(PARAMETER["Scale_Factor",0.9996],PARAMETER["Latitude_Of_Origin",0.0],)"
      R"(UNIT["Meter",1.0])")),
    32633);
  EXPECT_EQ(
    SridOf(OnWgs84(
      "another name",
      R"(PROJECTION["Transverse_Mercator"],PARAMETER["False_Easting",500000.0],)"
      R"(PARAMETER["False_Northing",10000000.0],PARAMETER["Central_Meridian",-141],)"
      R"(PARAMETER["Scale_Factor",0.9996],PARAMETER["Latitude_Of_Origin",0.0],)"
      R"(UNIT["Meter",1.0])")),
    32707);
  EXPECT_EQ(
    SridOf(OnWgs84(
      "WGS_1984_Web_Mercator_Auxiliary_Sphere",
      R"(PROJECTION["Mercator_Auxiliary_Sphere"],PARAMETER["False_Easting",0.0],)"
      R"(PARAMETER["False_Northing",0.0],PARAMETER["Central_Meridian",0.0],)"
      R"(PARAMETER["Standard_Parallel_1",0.0],PARAMETER["Auxiliary_Sphere_Type",0.0],)"
      R"(UNIT["Meter",1.0])")),
    3857);
  EXPECT_EQ(
    SridOf(
      R"(PROJCS["RGF_1993_Lambert_93",GEOGCS["GCS_RGF_1993",DATUM["D_RGF_1993",)"
      R"(SPHEROID["GRS_1980",6378137.0,298.257222101]],PRIMEM["Greenwich",0.0],)"
      R"(UNIT["Degree",0.0174532925199433]],PROJECTION["Lambert_Conformal_Conic"],)"
      R"(PARAMETER["False_Easting",700000.0],PARAMETER["False_Northing",6600000.0],)"
      R"(PARAMETER["Central_Meridian",3.0],PARAMETER["Standard_Parallel_1",49.0],)"
      R"(PARAMETER["Standard_Parallel_2",44.0],PARAMETER["Latitude_Of_Origin",46.5],)"
      R"(UNIT["Meter",1.0]])"),
    2154);
  EXPECT_EQ(
    SridOf(
      R"(PROJCS["NAD_1983_StatePlane_New_York_Long_Island_FIPS_3104_Feet",)"
      R"(GEOGCS["GCS_North_American_1983",DATUM["D_North_American_1983",)"
      R"(SPHEROID["GRS_1980",6378137.0,298.257222101]],PRIMEM["Greenwich",0.0],)"
      R"(UNIT["Degree",0.0174532925199433]],PROJECTION["Lambert_Conformal_Conic"],)"
      R"(PARAMETER["False_Easting",984250.0],PARAMETER["False_Northing",0.0],)"
      R"(PARAMETER["Central_Meridian",-74.0],)"
      R"(PARAMETER["Standard_Parallel_1",40.66666666666666],)"
      R"(PARAMETER["Standard_Parallel_2",41.03333333333333],)"
      R"(PARAMETER["Latitude_Of_Origin",40.16666666666666],)"
      R"(UNIT["Foot_US",0.3048006096012192]])"),
    2263);
}

TEST(CoordinateSystemReaderTest, MeridiansOtherThanGreenwich) {
  constexpr std::string_view kStart =
    R"(GEOGCS["GCS_NTF_Paris",DATUM["D_NTF",)"
    R"(SPHEROID["Clarke_1880_IGN",6378249.2,293.4660212936265]],)";
  EXPECT_EQ(
    SridOf(
      std::string{kStart} +
      R"(PRIMEM["Paris",2.337229166666667],UNIT["Grad",0.01570796326794897]])"),
    4807);
  EXPECT_EQ(
    SridOf(std::string{kStart} +
           R"(PRIMEM["Paris",2.5969213],UNIT["Grad",0.01570796326794897]])"),
    4807);
  EXPECT_EQ(
    SridOf(std::string{kStart} +
           R"(PRIMEM["Greenwich",0],UNIT["Degree",0.0174532925199433]])"),
    4275);
}

TEST(CoordinateSystemReaderTest, IdentifiersWin) {
  EXPECT_EQ(SridOf("PROJCS[\"anything\",GEOGCS[\"WGS 84\",AUTHORITY[\"EPSG\","
                   "\"4326\"]],AUTHORITY[\"EPSG\",\"31467\"]]\n"),
            31467);
  EXPECT_EQ(SridOf(R"(GEOGCRS["x",ID["EPSG",4258]])"), 4258);
  EXPECT_EQ(SridOf(R"({"type":"GeographicCRS","name":"x",)"
                   R"("id":{"authority":"ESRI","code":104903}})"),
            104903);
}

struct Place {
  double x;
  double y;
};

class PlaceInside {
 public:
  explicit PlaceInside(const CoordinateSystem& system)
    : _is_flat{!system.IsLonLat()} {
    const auto area = system.AreaOfUse();
    const auto turn = area.west > area.east ? 36000 : 0;
    _place = {(area.west + area.east + turn) / 200.0,
              (area.south + area.north) / 200.0};
  }

  Place In(const ProjectionSpec& spec) const {
    static const auto kWgs84 = *CoordinateSystem::Find(4326)->Spec();
    auto place = _place;
    irs::geo::Reprojection{kWgs84, spec}.Apply(&place.x, &place.y, nullptr, 1);
    return place;
  }

  bool AreClose(const Place& left, const Place& right) const {
    const auto most = _is_flat ? 1e-4 : 1e-9;
    return std::isnan(left.x) == std::isnan(right.x) &&
           !(std::abs(left.x - right.x) > most) &&
           !(std::abs(left.y - right.y) > most);
  }

 private:
  bool _is_flat;
  Place _place;
};

TEST(CoordinateSystemReaderTest, EverySystemIsReadBackFromItsTexts) {
  using Format = CoordinateSystem::Format;
  for (size_t at = 0; at != CoordinateSystem::Count(); ++at) {
    const auto system = CoordinateSystem::At(at);
    const auto spec = system.Spec();
    if (!spec) {
      continue;
    }
    const PlaceInside inside{system};
    const auto place = inside.In(*spec);
    for (const auto format : {Format::Wkt1, Format::Wkt2, Format::ProjJson}) {
      const auto text = system.Text(format);
      const bool is_lossy =
        format == Format::Wkt1 &&
        (spec->axes != irs::geo::AxisOrder::EastNorth ||
         system.IsDeprecated() || spec->flattening != spec->datum.flattening);
      if (text.empty() || is_lossy) {
        continue;
      }
      const auto named = ReadCoordinateSystem(text);
      ASSERT_TRUE(named) << text << '\n' << named.error();
      ASSERT_TRUE(named->known) << text;
      EXPECT_EQ(named->known->Srid(), system.Srid()) << text;
      const auto nameless = WithoutIdentifiers(text);
      const auto written = ReadCoordinateSystem(nameless);
      ASSERT_TRUE(written) << nameless << '\n' << written.error();
      ASSERT_TRUE(written->spec) << nameless << '\n' << written->spec.error();
      EXPECT_FALSE(written->known) << nameless;
      EXPECT_TRUE(written->Identify()) << nameless;
      if (system.IsDeprecated() || system.Authority() != "EPSG") {
        continue;
      }
      auto read = *written->spec;
      read.area = spec->area;
      EXPECT_TRUE(inside.AreClose(inside.In(read), place)) << nameless;
    }
  }
}

TEST(CoordinateSystemReaderTest, EverySystemIsReadBackFromItsProjString) {
  for (size_t at = 0; at != CoordinateSystem::Count(); ++at) {
    const auto system = CoordinateSystem::At(at);
    const auto spec = system.Spec();
    const auto text = system.Text(CoordinateSystem::Format::Proj);
    if (!spec || text.empty()) {
      continue;
    }
    const auto written = ReadCoordinateSystem(text);
    ASSERT_TRUE(written && written->spec) << system.Srid() << ' ' << text;
    auto read = *written->spec;
    EXPECT_NEAR(read.datum.radius, spec->datum.radius, 1e-3) << text;
    EXPECT_NEAR(read.flattening, spec->flattening, 1e-10) << text;
    EXPECT_NEAR(read.datum.meridian, spec->datum.meridian, 1e-8) << text;
    read.datum = spec->datum;
    read.area = spec->area;
    read.angle_unit = spec->angle_unit;
    const PlaceInside inside{system};
    const auto ours = inside.In(read);
    const auto theirs = inside.In(*spec);
    EXPECT_TRUE(inside.AreClose(ours, theirs))
      << system.Srid() << ' ' << text << ' ' << ours.x << ' ' << ours.y << ' '
      << theirs.x << ' ' << theirs.y;
  }
}

TEST(CoordinateSystemReaderTest, Problems) {
  EXPECT_EQ(ProblemOf(""), "Expected a definition at position 0");
  EXPECT_EQ(ProblemOf("GEOGCS"), "");
  EXPECT_EQ(ProblemOf("GEOGCRS[\"x\""),
            "Expected ']' but got end of input at position 11");
  EXPECT_EQ(ProblemOf("GEOGCRS[\"x"),
            "Unterminated string starting at position 9");
  EXPECT_EQ(ProblemOf("GEOGCRS[\"x\"] and more"),
            "Unexpected text at position 13");
  EXPECT_EQ(ProblemOf("LOCAL_CS[\"x\"]"),
            "a system of the kind LOCAL_CS is not supported");
  EXPECT_EQ(ProblemOf(OnWgs84("x", R"(PROJECTION["Fuller"],UNIT["Meter",1])")),
            "the projection \"Fuller\" is not supported");
  EXPECT_EQ(ProblemOf(OnWgs84("x", R"(PROJECTION["Mercator"],)"
                                   R"(PARAMETER["Twist",3],UNIT["Meter",1])")),
            "the parameter \"Twist\" is not known");
  EXPECT_EQ(ProblemOf("{"), "it is not valid JSON");
  EXPECT_EQ(ProblemOf("[]"), "Expected a definition at position 0");
  EXPECT_EQ(ProblemOf(R"({"type":"VerticalCRS"})"),
            "a system of the type VerticalCRS is not supported");
  EXPECT_EQ(ProblemOf(R"({"type":"BoundCRS"})"),
            "it names no coordinate system");
  std::string deep;
  for (int level = 0; level != 200; ++level) {
    deep += "A[";
  }
  EXPECT_EQ(ProblemOf(deep), "WKT input is too deeply nested to parse");
}

TEST(CoordinateSystemReaderTest, ShiftsOfTheirOwn) {
  const auto britain = ReadCoordinateSystem(
    R"(GEOGCS["OSGB 1936",DATUM["OSGB_1936",SPHEROID["Airy 1830",6377563.396,)"
    R"(299.3249646],TOWGS84[446.448,-125.157,542.06,0.15,0.247,0.842,-20.489]],)"
    R"(PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433],)"
    R"(AUTHORITY["EPSG","4277"]])");
  ASSERT_TRUE(britain);
  ASSERT_TRUE(britain->datum.own);
  EXPECT_EQ(britain->datum.own->values[6], -20.489);

  const auto bound = ReadCoordinateSystem(
    R"(BOUNDCRS[SOURCECRS[GEOGCRS["x",DATUM["y",ELLIPSOID["Bessel 1841",)"
    R"(6377397.155,299.1528128]],CS[ellipsoidal,2],AXIS["lat",north],)"
    R"(AXIS["lon",east],ANGLEUNIT["degree",0.0174532925199433]]],)"
    R"(TARGETCRS[GEOGCRS["WGS 84",ID["EPSG",4326]]],)"
    R"(ABRIDGEDTRANSFORMATION["z",METHOD["Coordinate Frame rotation"],)"
    R"(PARAMETER["X-axis translation",598.1],PARAMETER["X-axis rotation",0.2],)"
    R"(PARAMETER["Scale difference",1.0000067]]])");
  ASSERT_TRUE(bound);
  ASSERT_TRUE(bound->datum.own);
  EXPECT_EQ(bound->datum.own->values[0], 598.1);
  EXPECT_EQ(bound->datum.own->values[3], -0.2);
  EXPECT_NEAR(bound->datum.own->values[6], 6.7, 1e-6);
  EXPECT_EQ(bound->datum.radius, 6377397.155);

  EXPECT_EQ(
    ProblemOf(
      R"(BOUNDCRS[SOURCECRS[GEOGCRS["x",ID["EPSG",4267]]],TARGETCRS[GEOGCRS["y"]],)"
      R"(ABRIDGEDTRANSFORMATION["z",METHOD["NTv2"],)"
      R"(PARAMETERFILE["file","ntv2_0.gsb"]]])"),
    "the transformation \"NTv2\" is not supported");
}

TEST(CoordinateSystemReaderTest, UnitsOfJson) {
  const auto system = ReadCoordinateSystem(
    R"({"type":"ProjectedCRS","name":"mine","base_crs":{"name":"b","datum":)"
    R"({"type":"GeodeticReferenceFrame","name":"d","ellipsoid":{"name":"e",)"
    R"("semi_major_axis":6378137,"inverse_flattening":298.257222101}}},)"
    R"("conversion":{"name":"c","method":{"name":"Transverse Mercator"},)"
    R"("parameters":[{"name":"Longitude of natural origin","value":15,)"
    R"("unit":"degree"},{"name":"Scale factor at natural origin","value":2,)"
    R"("unit":"unity"},{"name":"False easting","value":10,"unit":)"
    R"({"type":"LinearUnit","name":"US survey foot","conversion_factor":)"
    R"(0.304800609601219}}]},"coordinate_system":{"subtype":"Cartesian",)"
    R"("axis":[{"name":"N","direction":"north","unit":"metre"},)"
    R"({"name":"E","direction":"east","unit":"metre"}]},)"
    R"("bbox":{"south_latitude":40,"west_longitude":-10.5,)"
    R"("north_latitude":1e9,"east_longitude":20}})");
  ASSERT_TRUE(system);
  ASSERT_TRUE(system->spec);
  EXPECT_FALSE(system->Identify());
  const auto& spec = *system->spec;
  EXPECT_EQ(spec.kind, ProjectionSpec::Kind::TransverseMercator);
  EXPECT_EQ(spec.radius, 6378137);
  EXPECT_EQ(spec.longitude, 15);
  EXPECT_EQ(spec.scale, 2);
  EXPECT_DOUBLE_EQ(spec.easting, 10 * 1200 / 3937.0);
  EXPECT_EQ(spec.area,
            (irs::geo::Area{
              .west = -1050, .south = 4000, .east = 2000, .north = 9000}));
}
