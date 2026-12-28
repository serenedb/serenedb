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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/match.h>

#include <cstdint>
#include <fstream>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/formats/shapefile/files.hpp"
#include "server/formats/shapefile/projection.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

namespace shp = irs::shapefile;

struct Point {
  double x;
  double y;
};

struct Bytes {
  std::string data;

  Bytes& Big32(uint32_t value) {
    char bytes[4];
    absl::big_endian::Store32(bytes, value);
    data.append(bytes, 4);
    return *this;
  }
  Bytes& Little16(uint16_t value) {
    char bytes[2];
    absl::little_endian::Store16(bytes, value);
    data.append(bytes, 2);
    return *this;
  }
  Bytes& Little32(uint32_t value) {
    char bytes[4];
    absl::little_endian::Store32(bytes, value);
    data.append(bytes, 4);
    return *this;
  }
  Bytes& Double(double value) {
    char bytes[8];
    absl::little_endian::Store<double>(bytes, value);
    data.append(bytes, 8);
    return *this;
  }
  Bytes& Text(std::string_view text, size_t width) {
    data.append(text.substr(0, width));
    data.append(width - std::min(width, text.size()), '\0');
    return *this;
  }
  Bytes& Raw(std::string_view text) {
    data.append(text);
    return *this;
  }
};

std::string Header(int32_t type, uint32_t words) {
  Bytes header;
  header.Big32(9994);
  for (int i = 0; i < 5; ++i) {
    header.Big32(0);
  }
  header.Big32(words).Little32(1000).Little32(type);
  for (const auto bound : {1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5, 8.5}) {
    header.Double(bound);
  }
  return header.data;
}

std::string PointRecord(uint32_t number, Point point) {
  Bytes record;
  record.Big32(number).Big32(10).Little32(1).Double(point.x).Double(point.y);
  return record.data;
}

struct Shapefile {
  std::string shp;
  std::string shx;
};

Shapefile Points(const std::vector<Point>& points) {
  std::string records;
  Bytes index;
  for (uint32_t i = 0; i < points.size(); ++i) {
    index.Big32(static_cast<uint32_t>((100 + records.size()) / 2)).Big32(10);
    records += PointRecord(i + 1, points[i]);
  }
  return {.shp = Header(1, static_cast<uint32_t>((100 + records.size()) / 2)) +
                 records,
          .shx = Header(1, static_cast<uint32_t>(50 + 4 * points.size())) +
                 index.data};
}

class ShpReader : public shp::ShpFile {
 public:
  using shp::ShpFile::ShpFile;

  std::span<const shp::Shape> Read(uint32_t first, uint32_t count,
                                   uint64_t most_bytes) {
    Locate(first, count, most_bytes, _buffer);
    _rows.resize(_buffer.records.size());
    absl::c_iota(_rows, 0U);
    ShpFile::Read(first, _rows, _buffer);
    return _buffer.shapes;
  }

 private:
  shp::ShapeBuffer _buffer;
  std::vector<uint32_t> _rows;
};

class DbfReader : public shp::DbfFile {
 public:
  using shp::DbfFile::DbfFile;

  uint32_t Read(uint32_t first, uint32_t count) {
    return DbfFile::Read(first, count, _buffer);
  }
  std::string_view Value(uint32_t row, const shp::Field& field) const {
    return DbfFile::Value(_buffer, row, field);
  }
  bool IsDeleted(uint32_t row) const {
    return DbfFile::IsDeleted(_buffer, row);
  }

 private:
  irs::ScratchVector<std::byte> _buffer;
};

class ShapefileTest : public TestBase {
 protected:
  void SetUp() override {
    TestBase::SetUp();
    _fs = duckdb::FileSystem::CreateLocal();
  }

  std::string Write(std::string_view name, std::string_view bytes) const {
    const auto path = (test_dir() / name).string();
    std::ofstream out(path, std::ios::binary);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    return path;
  }

  std::string Write(std::string_view base, const Shapefile& file) const {
    Write(std::string{base} + ".shx", file.shx);
    return Write(std::string{base} + ".shp", file.shp);
  }

  duckdb::FileSystem& Fs() const { return *_fs; }

  template<typename Read>
  void ExpectError(Read&& read, int code, std::string_view message) const {
    try {
      read();
      FAIL() << "expected an error with \"" << message << "\"";
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, code) << e.message();
      EXPECT_TRUE(absl::StrContains(e.message(), message)) << e.message();
    }
  }

 private:
  std::unique_ptr<duckdb::FileSystem> _fs;
};

TEST_F(ShapefileTest, HeaderGivesTypeCountAndBounds) {
  const auto path = Write("points", Points({{1, 2}, {3, 4}, {5, 6}}));
  const ShpReader reader(Fs(), path);
  EXPECT_EQ(reader.Type(), shp::ShapeType::Point);
  EXPECT_EQ(reader.Count(), 3U);
  EXPECT_EQ(reader.Min(), (std::array<double, 4>{1.5, 2.5, 5.5, 7.5}));
  EXPECT_EQ(reader.Max(), (std::array<double, 4>{3.5, 4.5, 6.5, 8.5}));
}

TEST_F(ShapefileTest, BatchStopsAtByteBudgetButTakesOneShape) {
  const auto path = Write("points", Points({{1, 2}, {3, 4}, {5, 6}, {7, 8}}));
  ShpReader reader(Fs(), path);
  const auto two = reader.Read(0, 4, 60);
  ASSERT_EQ(two.size(), 2U);
  EXPECT_EQ(shp::PointX(two[1], 0), 3);
  EXPECT_EQ(shp::PointY(two[1], 0), 4);
  const auto one = reader.Read(2, 2, 1);
  ASSERT_EQ(one.size(), 1U);
  EXPECT_EQ(shp::PointX(one[0], 0), 5);
  const auto rest = reader.Read(2, 2, 1 << 20);
  ASSERT_EQ(rest.size(), 2U);
  EXPECT_EQ(shp::PointY(rest[1], 0), 8);
}

TEST_F(ShapefileTest, IndexMayListShapesOutOfFileOrderAndWithGaps) {
  const auto first = PointRecord(1, {1, 2});
  const auto second = PointRecord(2, {3, 4});
  const auto third = PointRecord(3, {5, 6});
  const std::string gap(4, '\0');
  const auto records = third + gap + first + second;
  Bytes index;
  index.Big32((100 + 28 + 4) / 2).Big32(10);
  index.Big32((100 + 28 + 4 + 28) / 2).Big32(10);
  index.Big32(100 / 2).Big32(10);
  const auto path = Write(
    "scattered",
    Shapefile{
      .shp =
        Header(1, static_cast<uint32_t>((100 + records.size()) / 2)) + records,
      .shx = Header(1, 50 + 4 * 3) + index.data});
  ShpReader reader(Fs(), path);
  const auto shapes = reader.Read(0, 3, 1 << 20);
  ASSERT_EQ(shapes.size(), 3U);
  for (uint32_t i = 0; i < 3; ++i) {
    EXPECT_EQ(shp::PointX(shapes[i], 0), 2 * i + 1);
    EXPECT_EQ(shp::PointY(shapes[i], 0), 2 * i + 2);
  }
}

TEST_F(ShapefileTest, PartsAndNullShapes) {
  Bytes line;
  line.Little32(3);
  for (int i = 0; i < 4; ++i) {
    line.Double(0);
  }
  line.Little32(2).Little32(3).Little32(0).Little32(2);
  line.Double(1).Double(2).Double(3).Double(4).Double(5).Double(6);
  Bytes records;
  records.Big32(1)
    .Big32(static_cast<uint32_t>(line.data.size() / 2))
    .Raw(line.data);
  records.Big32(2).Big32(2).Little32(0);
  Bytes index;
  index.Big32(50).Big32(static_cast<uint32_t>(line.data.size() / 2));
  index.Big32(static_cast<uint32_t>((100 + 8 + line.data.size()) / 2)).Big32(2);
  const auto path = Write(
    "lines",
    Shapefile{
      .shp = Header(3, static_cast<uint32_t>((100 + records.data.size()) / 2)) +
             records.data,
      .shx = Header(3, 50 + 4 * 2) + index.data});
  ShpReader reader(Fs(), path);
  const auto shapes = reader.Read(0, 2, 1 << 20);
  ASSERT_EQ(shapes.size(), 2U);
  EXPECT_EQ(shapes[0].type, shp::ShapeType::PolyLine);
  EXPECT_EQ(shapes[0].part_count, 2U);
  EXPECT_EQ(shapes[0].point_count, 3U);
  EXPECT_EQ(shp::PartStart(shapes[0], 1), 2U);
  EXPECT_EQ(shp::PointY(shapes[0], 2), 6);
  EXPECT_EQ(shapes[1].type, shp::ShapeType::Null);
}

TEST_F(ShapefileTest, UppercaseExtensions) {
  const auto file = Points({{1, 2}});
  Write("upper.SHX", file.shx);
  Write("upper.SHP", file.shp);
  ShpReader reader(Fs(), (test_dir() / "upper.shp").string());
  EXPECT_EQ(reader.Read(0, 1, 1 << 20).size(), 1U);
}

TEST_F(ShapefileTest, MissingFiles) {
  const auto file = Points({{1, 2}});
  const auto path = Write("alone.shp", file.shp);
  ExpectError([&] { ShpReader reader(Fs(), path); }, ERRCODE_UNDEFINED_FILE,
              "alone.shx\" or \"");
  ExpectError(
    [&] { ShpReader reader(Fs(), (test_dir() / "none.shp").string()); },
    ERRCODE_UNDEFINED_FILE, "none.shp\" or \"");
}

TEST_F(ShapefileTest, CorruptIndex) {
  const auto file = Points({{1, 2}, {3, 4}});
  Write("short.shx", file.shx.substr(0, 99));
  ExpectError([&] { ShpReader reader(Fs(), Write("short.shp", file.shp)); },
              ERRCODE_IO_ERROR, "the .shx header is 99 bytes long");

  auto no_code = file.shx;
  no_code[2] = 0;
  Write("nocode.shx", no_code);
  ExpectError([&] { ShpReader reader(Fs(), Write("nocode.shp", file.shp)); },
              ERRCODE_IO_ERROR, "the .shx header has no file code");

  Write("fewer.shx", file.shx.substr(0, 108));
  ExpectError([&] { ShpReader reader(Fs(), Write("fewer.shp", file.shp)); },
              ERRCODE_IO_ERROR, "the .shx file is too short for its 2 shapes");

  auto huge_count = file.shx;
  absl::big_endian::Store32(huge_count.data() + 24, 0x7FFFFFFF);
  Write("huge.shx", huge_count);
  ExpectError([&] { ShpReader reader(Fs(), Write("huge.shp", file.shp)); },
              ERRCODE_IO_ERROR, "the .shx header claims");

  Write("tinyshp.shx", file.shx);
  ExpectError(
    [&] {
      ShpReader reader(Fs(), Write("tinyshp.shp", file.shp.substr(0, 50)));
    },
    ERRCODE_IO_ERROR, "the .shp header is 50 bytes long");
}

TEST_F(ShapefileTest, CorruptRecords) {
  auto past_end = Points({{1, 2}, {3, 4}});
  past_end.shp.resize(past_end.shp.size() - 1);
  ShpReader truncated(Fs(), Write("truncated", past_end));
  ExpectError([&] { truncated.Read(0, 2, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 2 runs past the end of the .shp file");

  auto bad_offset = Points({{1, 2}});
  absl::big_endian::Store32(bad_offset.shx.data() + 100, 0x80000000);
  ShpReader offset(Fs(), Write("offset", bad_offset));
  ExpectError([&] { offset.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "the .shx file places shape 1 at word 2147483648");

  auto other_type = Points({{1, 2}});
  absl::little_endian::Store32(other_type.shp.data() + 108, 8);
  ShpReader mixed(Fs(), Write("mixed", other_type));
  ExpectError([&] { mixed.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 has type 8 in a file of type 1");

  auto short_point = Points({{1, 2}});
  absl::big_endian::Store32(short_point.shx.data() + 104, 1);
  ShpReader point(Fs(), Write("shortpoint", short_point));
  ExpectError([&] { point.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 is 2 bytes long");

  auto no_type = Points({{1, 2}});
  absl::big_endian::Store32(no_type.shx.data() + 104, 0);
  ShpReader empty(Fs(), Write("notype", no_type));
  ExpectError([&] { empty.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 is 0 bytes long");
}

TEST_F(ShapefileTest, CorruptParts) {
  const auto write = [&](std::string_view name, int32_t type, uint32_t parts,
                         uint32_t points, const std::vector<uint32_t>& starts,
                         uint32_t extra) {
    Bytes content;
    content.Little32(type);
    for (int i = 0; i < 4; ++i) {
      content.Double(0);
    }
    if (type == 8) {
      content.Little32(points);
    } else {
      content.Little32(parts).Little32(points);
      for (const auto start : starts) {
        content.Little32(start);
      }
    }
    for (uint32_t i = 0; i < extra; ++i) {
      content.Double(0).Double(0);
    }
    Bytes records;
    records.Big32(1)
      .Big32(static_cast<uint32_t>(content.data.size() / 2))
      .Raw(content.data);
    Bytes index;
    index.Big32(50).Big32(static_cast<uint32_t>(content.data.size() / 2));
    return Write(
      name, Shapefile{.shp = Header(type, static_cast<uint32_t>(
                                            (100 + records.data.size()) / 2)) +
                             records.data,
                      .shx = Header(type, 54) + index.data});
  };
  ShpReader late(Fs(), write("late", 5, 2, 3, {0, 3}, 3));
  ExpectError([&] { late.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 starts part 1 at point 3 of 3");
  ShpReader back(Fs(), write("back", 3, 2, 3, {1, 1}, 3));
  ExpectError([&] { back.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 starts part 1 at point 1 of 3");
  ShpReader few(Fs(), write("few", 3, 1, 5, {0}, 4));
  ExpectError([&] { few.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 has 1 parts and 5 points");
  ShpReader nothing(Fs(), write("nothing", 3, 1, 0, {1}, 0));
  ExpectError([&] { nothing.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 starts part 0 at point 1 of 0");
  ShpReader multi(Fs(), write("multi", 8, 0, 3, {}, 2));
  ExpectError([&] { multi.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 has 3 points");
  ExpectError(
    [&] { ShpReader patches{Fs(), write("patches", 31, 0, 0, {}, 2)}; },
    ERRCODE_FEATURE_NOT_SUPPORTED,
    "has shapes of type 31, which are not supported");
}

TEST_F(ShapefileTest, ShortRecordsOfEachType) {
  const auto write = [&](std::string_view name, int32_t type, uint32_t size) {
    Bytes content;
    content.Little32(type);
    content.Raw(std::string(size - 4, '\0'));
    Bytes records;
    records.Big32(1).Big32(size / 2).Raw(content.data);
    Bytes index;
    index.Big32(50).Big32(size / 2);
    return Write(
      name, Shapefile{.shp = Header(type, static_cast<uint32_t>(
                                            (100 + records.data.size()) / 2)) +
                             records.data,
                      .shx = Header(type, 54) + index.data});
  };
  ShpReader point(Fs(), write("point", 1, 18));
  ExpectError([&] { point.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 is 18 bytes long");
  ShpReader multi(Fs(), write("multi", 8, 38));
  ExpectError([&] { multi.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 is 38 bytes long");
  ShpReader polygon(Fs(), write("polygon", 5, 42));
  ExpectError([&] { polygon.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 is 42 bytes long");
}

std::string Dbf(uint32_t count, uint16_t record_size,
                const std::vector<std::string>& descriptors,
                std::string_view records) {
  Bytes dbf;
  dbf.Raw(std::string{"\x03\x7d\x01\x01", 4}).Little32(count);
  dbf.Little16(static_cast<uint16_t>(32 + 32 * descriptors.size() + 1));
  dbf.Little16(record_size).Raw(std::string(20, '\0'));
  for (const auto& descriptor : descriptors) {
    dbf.Raw(descriptor);
  }
  dbf.Raw("\x0d").Raw(records);
  return dbf.data;
}

std::string Descriptor(std::string_view name, char type, uint8_t width,
                       uint8_t decimals) {
  Bytes descriptor;
  descriptor.Text(name, 11)
    .Raw(std::string{&type, 1})
    .Raw(std::string(4, '\0'));
  descriptor.Raw(std::string{static_cast<char>(width)})
    .Raw(std::string{static_cast<char>(decimals)})
    .Raw(std::string(14, '\0'));
  return descriptor.data;
}

TEST_F(ShapefileTest, DbfFieldsAndValues) {
  const auto first = std::string{" "} + std::string{"ab\0zz ", 6} + " 1 " +
                     " 12345678901" + "      1.50" + "20240229" + "T";
  const auto second = std::string{" "} + "      " + "  *" +
                      std::string(12, ' ') + std::string(10, ' ') + "00000000" +
                      "?";
  const auto path =
    Write("values.dbf",
          Dbf(2, 1 + 6 + 3 + 12 + 10 + 8 + 1,
              {Descriptor("NAME", 'C', 6, 0), Descriptor("I", 'N', 3, 0),
               Descriptor("BIG   ", 'N', 12, 0), Descriptor("F", 'F', 10, 2),
               Descriptor("D", 'D', 8, 0), Descriptor("L", 'L', 1, 0)},
              first + second));
  DbfReader reader(Fs(), path);
  const auto fields = reader.Fields();
  ASSERT_EQ(fields.size(), 6U);
  EXPECT_EQ(fields[0].name, "NAME");
  EXPECT_EQ(fields[2].name, "BIG");
  EXPECT_EQ(fields[0].kind, shp::FieldKind::String);
  EXPECT_EQ(fields[1].kind, shp::FieldKind::Integer);
  EXPECT_EQ(fields[2].kind, shp::FieldKind::Double);
  EXPECT_EQ(fields[3].kind, shp::FieldKind::Double);
  EXPECT_EQ(fields[3].decimals, 2);
  EXPECT_EQ(fields[4].kind, shp::FieldKind::Date);
  EXPECT_EQ(fields[5].kind, shp::FieldKind::Logical);
  EXPECT_EQ(fields[5].offset, 40U);
  EXPECT_EQ(reader.Count(), 2U);
  ASSERT_EQ(reader.Read(0, 5), 2U);
  EXPECT_EQ(reader.Value(0, fields[0]), "ab");
  EXPECT_EQ(reader.Value(0, fields[1]), "1");
  EXPECT_EQ(reader.Value(0, fields[2]), "12345678901");
  EXPECT_EQ(reader.Value(0, fields[3]), "1.50");
  EXPECT_EQ(reader.Value(0, fields[4]), "20240229");
  EXPECT_EQ(reader.Value(0, fields[5]), "T");
  EXPECT_EQ(reader.Value(1, fields[0]), "");
  EXPECT_EQ(reader.Value(1, fields[1]), "*");
  EXPECT_EQ(reader.Value(1, fields[2]), "");
  EXPECT_EQ(reader.Value(1, fields[4]), "00000000");
  EXPECT_EQ(reader.Value(1, fields[5]), "?");
  ASSERT_EQ(reader.Read(1, 5), 1U);
  EXPECT_EQ(reader.Value(0, fields[5]), "?");
  EXPECT_EQ(reader.Read(2, 5), 0U);
}

TEST_F(ShapefileTest, CorruptDbf) {
  const auto one = Descriptor("A", 'N', 5, 0);
  ExpectError(
    [&] { DbfReader reader(Fs(), Write("tiny.dbf", std::string(10, '\0'))); },
    ERRCODE_IO_ERROR, "the .dbf header is 10 bytes long");
  ExpectError(
    [&] {
      DbfReader reader(Fs(), Write("zero.dbf", Dbf(1, 0, {one}, "      ")));
    },
    ERRCODE_IO_ERROR, "bytes per record");
  ExpectError(
    [&] {
      DbfReader reader(Fs(), Write("wide.dbf", Dbf(1, 4, {one}, "    ")));
    },
    ERRCODE_IO_ERROR, "the .dbf fields take 6 bytes of a record of 4");
  DbfReader short_records(Fs(), Write("short.dbf", Dbf(2, 6, {one}, "     1")));
  ExpectError([&] { short_records.Read(0, 2); }, ERRCODE_IO_ERROR,
              "record 2 runs past the end of the .dbf file");
  ExpectError([&] { short_records.Read(2 - 1, 1); }, ERRCODE_IO_ERROR,
              "record 2 runs past the end of the .dbf file");
}

TEST_F(ShapefileTest, HeightsAndMeasures) {
  const auto write = [&](std::string_view name, int32_t type,
                         const Bytes& content) {
    const auto words = static_cast<uint32_t>(content.data.size() / 2);
    Bytes records;
    records.Big32(1).Big32(words).Raw(content.data);
    Bytes index;
    index.Big32(50).Big32(words);
    return Write(
      name, Shapefile{.shp = Header(type, static_cast<uint32_t>(
                                            (100 + records.data.size()) / 2)) +
                             records.data,
                      .shx = Header(type, 54) + index.data});
  };
  constexpr double kNoMeasure = -1e39;
  Bytes point;
  point.Little32(11).Double(1).Double(2).Double(3).Double(4);
  ShpReader points{Fs(), write("pointz", 11, point)};
  const auto z = points.Read(0, 1, 1 << 20)[0];
  EXPECT_EQ(shp::PointY(z, 0), 2);
  EXPECT_EQ(shp::PointZ(z, 0), 3);
  EXPECT_EQ(shp::PointM(z, 0), 4);

  Bytes line;
  line.Little32(13).Double(0).Double(0).Double(0).Double(0);
  line.Little32(1).Little32(2).Little32(0);
  line.Double(1).Double(2).Double(3).Double(4);
  line.Double(5).Double(6).Double(5).Double(6);
  const auto without_measures = line;
  line.Double(7).Double(8).Double(7).Double(kNoMeasure);
  ShpReader lines{Fs(), write("linez", 13, line)};
  const auto zm = lines.Read(0, 1, 1 << 20)[0];
  EXPECT_EQ(shp::PointX(zm, 1), 3);
  EXPECT_EQ(shp::PointZ(zm, 1), 6);
  EXPECT_EQ(shp::PointM(zm, 0), 7);
  EXPECT_TRUE(std::isnan(shp::PointM(zm, 1)));
  ShpReader flat{Fs(), write("linez_only", 13, without_measures)};
  EXPECT_EQ(flat.Read(0, 1, 1 << 20)[0].measures, nullptr);

  Bytes measured;
  measured.Little32(21).Double(1).Double(2).Double(9);
  ShpReader measures{Fs(), write("pointm", 21, measured)};
  const auto m = measures.Read(0, 1, 1 << 20)[0];
  EXPECT_EQ(m.heights, nullptr);
  EXPECT_EQ(shp::PointM(m, 0), 9);

  Bytes cut;
  cut.Little32(11).Double(1).Double(2);
  ShpReader short_point{Fs(), write("cut", 11, cut)};
  ExpectError([&] { short_point.Read(0, 1, 1 << 20); }, ERRCODE_IO_ERROR,
              "shape 1 is 20 bytes long");
}

TEST(ShapefileProjectionTest, NamesOfCoordinateSystems) {
  for (
    const auto& [wkt, srid] :
    std::initializer_list<std::pair<const char*, uint32_t>>{
      {R"(GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,298.257223563]],PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]])",
       4326},
      {R"(PROJCS["WGS_1984_UTM_Zone_33N",GEOGCS["GCS_WGS_1984"]])", 32633},
      {R"(PROJCS["WGS_1984_UTM_Zone_7S",GEOGCS["GCS_WGS_1984"]])", 32707},
      {R"(PROJCS["ETRS_1989_UTM_Zone_32N",GEOGCS["GCS_ETRS_1989"]])", 25832},
      {R"(PROJCS["WGS_1984_Web_Mercator_Auxiliary_Sphere",GEOGCS["GCS_WGS_1984"]])",
       3857},
      {"PROJCS[\"anything\",GEOGCS[\"WGS 84\",AUTHORITY[\"EPSG\",\"4326\"]],"
       "AUTHORITY[\"EPSG\",\"31467\"]]\n",
       31467},
    }) {
    EXPECT_EQ(shp::SridOfProjection(wkt), srid) << wkt;
  }
  for (const auto* wkt :
       {"", "GEOGCS", R"(PROJCS["WGS_1984_UTM_Zone_61N",GEOGCS["x"]])",
        R"(PROJCS["mine",GEOGCS["WGS 84",AUTHORITY["EPSG","4326"]]])"}) {
    EXPECT_FALSE(shp::SridOfProjection(wkt)) << wkt;
  }
}

TEST_F(ShapefileTest, BasePath) {
  EXPECT_EQ(shp::BasePath("dir/file.shp"), "dir/file");
  EXPECT_EQ(shp::BasePath("dir.d/file"), "dir.d/file");
  EXPECT_EQ(shp::BasePath("dir\\file.x.dbf"), "dir\\file.x");
  EXPECT_EQ(shp::BasePath(".shp"), ".shp");
  EXPECT_EQ(shp::BasePath("file"), "file");
}

}  // namespace
