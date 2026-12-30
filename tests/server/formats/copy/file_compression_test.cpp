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

#include <fstream>

#include "iresearch/io/cache/cached_file.hpp"
#include "iresearch/io/files/file_name_extensions.hpp"
#include "iresearch/io/files/gzip_file_system.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/io/files/pipe_file_system.hpp"
#include "iresearch/io/files/virtual_file_system.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/formats/copy/bind_options.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace duckdb;

class FileCompressionTest : public TestBase {};

TEST(FileCompression, LastPathComponent) {
  for (auto path : {"https://host/x.CsV.Gz?sig=a.zst", R"(\\?\C:\dir\x.CsV.Gz)",
                    "part/x.CsV.Gz"}) {
    auto parsed = ParseFileNameExtensions(path);
    EXPECT_EQ(parsed.format, "csv");
    EXPECT_EQ(parsed.compression, FileCompressionType::GZIP);
  }
  for (auto path : {"file:///tmp/report?2.csv.gz", "file:/tmp/report#2.csv",
                    "s3://b/report#2.csv", "gs://b/report?2.csv.gz",
                    "r2://b/report#2.CSV.ZST"}) {
    EXPECT_EQ(ParseFileNameExtensions(path).format, "csv");
  }
  EXPECT_EQ(ParseFileNameExtensions("local.csv?x.parquet").format, "parquet");
  EXPECT_EQ(ParseFileNameExtensions("local.csv?x").format, "csv?x");
  EXPECT_TRUE(
    ParseFileNameExtensions("https://host.csv?sig=x.parquet").format.empty());
  EXPECT_TRUE(ParseFileNameExtensions("file://host.parquet").format.empty());
  EXPECT_TRUE(ParseFileNameExtensions("dir.csv/part").format.empty());
  EXPECT_TRUE(ParseFileNameExtensions("data.").format.empty());
  EXPECT_EQ(ParseFileNameExtensions(".zst").compression,
            FileCompressionType::ZSTD);
}

TEST_F(FileCompressionTest, ObjectNameUsesS3Settings) {
  Connection connection;
  const std::string path = "s3://bucket/data.csv.gz?s3_region=us-east-1";
  auto check = [&](bool parameters) {
    sdb::ConnectionContext::Get(*connection.context)
      .RunFunctionInTransaction([&] {
        auto name = FileNameForRead(path, *connection.context);
        auto& fs = FileSystem::GetFileSystem(*connection.context);
        EXPECT_EQ(fs.JoinPath(path, "child"),
                  parameters
                    ? "s3://bucket/data.csv.gz/child?s3_region=us-east-1"
                    : path + "/child");
        EXPECT_EQ(fs.JoinPath(path, "part", "file"),
                  parameters
                    ? "s3://bucket/data.csv.gz/part/file?s3_region=us-east-1"
                    : path + "/part/file");
        EXPECT_EQ(name, parameters ? "s3://bucket/data.csv.gz" : path);
        EXPECT_EQ(ParseFileNameExtensions(name).compression.IsCompressed(),
                  parameters);
      });
  };
  check(false);
  const tests::ScopedSetting enabled{"s3_enable_deprecated_url_parameters",
                                     Value::BOOLEAN(true)};
  check(true);
  auto result = connection.Query(
    "CREATE SECRET pr2977 (TYPE s3, SCOPE 's3://bucket/', "
    "URL_COMPATIBILITY_MODE true)");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  check(false);
}

TEST_F(FileCompressionTest, ShortSequentialReads) {
  class ShortReads : public LocalFileSystem {
   public:
    int reads = 0;
    FileType GetFileType(FileHandle&) override {
      return FileType::FILE_TYPE_FIFO;
    }
    int64_t Read(FileHandle& handle, void* buffer, int64_t count) override {
      ++reads;
      return LocalFileSystem::Read(handle, buffer, std::min<int64_t>(1, count));
    }
  };
  auto source = std::make_unique<ShortReads>();
  auto& observed = *source;
  VirtualFileSystem fs(std::move(source));
  auto path = (test_dir() / "short.gz").string();
  auto read = [&](FileOpenFlags flags, size_t chunk = 16) {
    observed.reads = 0;
    auto file = fs.OpenFile(path, flags);
    EXPECT_EQ(observed.reads, 0);
    EXPECT_FALSE(file->CanSeek());
    EXPECT_ANY_THROW(file->Seek(0));
    EXPECT_ANY_THROW(file->SeekPosition());
    std::string result;
    char buf[16];
    while (auto count = file->Read(buf, chunk)) {
      result.append(buf, static_cast<size_t>(count));
    }
    return result;
  };
  auto detect = FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT;
  for (auto plain : {"", "\x1f", "abcde"}) {
    std::ofstream(path, std::ios::binary) << plain;
    EXPECT_EQ(read(detect), plain);
  }
  std::ofstream(path, std::ios::binary) << "\x1fxyz";
  EXPECT_EQ(read(detect, 1), "\x1fxyz");
  std::string truncated("\x1f\x8b\x08", 3);
  std::ofstream(path, std::ios::binary) << truncated;
  EXPECT_EQ(read(FileFlags::FILE_FLAGS_READ), truncated);
  EXPECT_ANY_THROW(read(detect));
}

TEST(FileCompression, IndependentFileOptions) {
  OpenFileInfo first("one");
  first.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  first.extended_info->file_size = 42;
  auto second = first;
  second.SetReadCompression(FileCompressionType::GZIP);
  EXPECT_TRUE(first.ReadCompression().IsAutoDetect());
  EXPECT_EQ(second.ReadCompression(), FileCompressionType::GZIP);
  EXPECT_EQ(second.extended_info->file_size.GetIndex(), 42);
}

TEST_F(FileCompressionTest, BufferedAndDirectReads) {
  auto& fs = irs::Runtime::Get().Files();
  std::string input((1 << 20) + 37, '\0');
  for (size_t i = 0; i < input.size(); ++i) {
    input[i] = static_cast<char>(i % 113);
  }
  for (const auto& codec :
       {FileCompressionType::GZIP, FileCompressionType::ZSTD}) {
    const auto path = (test_dir() / codec.ToString()).string();
    auto writer =
      fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                          FileFlags::FILE_FLAGS_FILE_CREATE_NEW | codec);
    writer->Write(input.data(), input.size());
    writer->Close();
    auto file = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | codec);
    std::string output(input.size(), '\0');
    ASSERT_EQ(file->Read(output.data(), 3), 3);
    file->Reset();
    ASSERT_EQ(file->Read(output.data(), 7), 7);
    ASSERT_EQ(file->Read(output.data() + 7, input.size() - 8),
              input.size() - 8);
    ASSERT_EQ(file->Read(&output.back(), 1), 1);
    EXPECT_EQ(output, input);
    EXPECT_EQ(file->Read(output.data(), 1), 0);
    file->Reset();
    ASSERT_EQ(file->Read(output.data(), output.size()), input.size());
    EXPECT_EQ(output, input);
  }
}

TEST_F(FileCompressionTest, StdinFormatSurvivesPlanningCopy) {
  Connection connection;
  auto statements = connection.ExtractStatements(
    "COPY imported FROM STDIN (FORMAT csv, SAMPLE_SIZE 1000, COMPRESSION "
    "gzip)");
  ASSERT_EQ(statements.size(), 1);
  const auto& parsed = irs::utils::downCast<CopyStatement>(*statements.front());
  CopyStatement execution(parsed);
  EXPECT_EQ(sdb::connector::BindCopyFromStdin(*connection.context, execution,
                                              std::nullopt),
            FileCompressionType::GZIP);
  EXPECT_FALSE(parsed.stdin_format);
  ASSERT_TRUE(execution.stdin_format);
  EXPECT_TRUE(execution.stdin_format->function.copy_from_bind);

  auto format = std::make_shared<sdb::catalog::CopyFormatDefinition>(
    *execution.stdin_format);
  format->function.copy_from_bind = nullptr;
  execution.stdin_format = std::move(format);
  auto result = connection.Query(execution.Copy());
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(
    result->GetError().contains("COPY FROM is not supported for FORMAT"))
    << result->GetError();
}

TEST_F(FileCompressionTest, RegisteredCodec) {
  class RegisteredGzip : public GZipFileSystem {
   public:
    FileCompressionType GetCompressionType() override {
      return FileCompressionType("registered_gzip");
    }
  };
  auto& fs = irs::Runtime::Get().Files();
  fs.RegisterCompressionFilesystem(std::make_unique<RegisteredGzip>());
  auto write_gzip = [&](const std::string& filename, std::string data) {
    auto path = (test_dir() / filename).string();
    auto writer = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                      FileCompressionType::GZIP);
    writer->Write(data.data(), data.size());
    writer->Close();
    return path;
  };
  std::string input = "id\n42\n";
  auto path = write_gzip("data.bin", input);
  auto reader = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileCompressionType("registered_gzip"));
  std::string result(input.size(), '\0');
  ASSERT_EQ(reader->Read(result.data(), result.size()), 6);
  EXPECT_EQ(result, input);

  Connection connection;
  CopyStatement statement;
  auto& info = *statement.info;
  info.is_from = true;
  info.format = "csv";
  info.options["compression"] = {Value("registered_gzip")};
  auto codec = sdb::connector::BindCopyFromStdin(*connection.context, statement,
                                                 CopyFormat::CSV);
  EXPECT_FALSE(statement.stdin_format);
  EXPECT_TRUE(info.options.empty());
  FileStreamDecoder decoder("STDIN");
  decoder.Start(codec, fs);
  std::ifstream raw(path, std::ios::binary);
  std::string packed(std::istreambuf_iterator<char>{raw}, {});
  std::string_view bytes(packed);
  char decoded[32];
  auto count = decoder.Decode(bytes, decoded);
  EXPECT_EQ(std::string_view(decoded, count), input);
  EXPECT_TRUE(decoder.Finish().empty());

  auto created = connection.Query("CREATE TEMP TABLE imported(id INTEGER)");
  ASSERT_FALSE(created->HasError()) << created->GetError();
  for (std::string option : {"compression", "file_compression"}) {
    for (std::string function : {"read_csv", "read_json"}) {
      auto name = write_gzip(function + option + ".data",
                             function == "read_csv" ? input : "{\"id\":42}\n");
      auto query = connection.Query("SELECT id FROM " + function + "('" + name +
                                    "', " + option + "='registered_gzip')");
      ASSERT_FALSE(query->HasError()) << query->GetError();
      EXPECT_EQ(query->Collection().GetValue(0, 0).GetValue<int64_t>(), 42);
      auto format = function == "read_csv" ? "csv, header true" : "json";
      auto copy =
        connection.Query("COPY imported FROM '" + name + "' (FORMAT " + format +
                         ", " + option + " 'registered_gzip')");
      ASSERT_FALSE(copy->HasError()) << copy->GetError();
    }
  }
  auto rows = connection.Query("SELECT count(*) FROM imported WHERE id = 42");
  ASSERT_FALSE(rows->HasError()) << rows->GetError();
  EXPECT_EQ(rows->Collection().GetValue(0, 0).GetValue<int64_t>(), 4);
  constexpr char header[] = "\x00\x00\x00\x0d\x0a\x09OSMHeader\x18\x02\x0a\x00";
  auto osm = write_gzip("empty.pbf", {header, sizeof(header) - 1});
  auto query = connection.Query("SELECT count(*) FROM ST_ReadOSM('" + osm +
                                "', file_compression='registered_gzip')");
  ASSERT_FALSE(query->HasError()) << query->GetError();
  EXPECT_EQ(query->Collection().GetValue(0, 0).GetValue<int64_t>(), 0);
}

TEST_F(FileCompressionTest, CacheUsesOpenedFile) {
  Connection connection;
  const tests::ScopedSetting cache_local{"cache_local_files",
                                         Value::BOOLEAN(true)};
  const tests::ScopedSetting validate{"validate_external_file_cache",
                                      Value("NO_VALIDATION")};
  class CountOpens : public LocalFileSystem {
   public:
    int opens = 0;
    std::unique_ptr<FileHandle> OpenFile(
      const std::string& path, FileOpenFlags flags,
      optional_ptr<FileOpener> opener) override {
      ++opens;
      return LocalFileSystem::OpenFile(path, flags, opener);
    }
  };
  auto source = std::make_unique<CountOpens>();
  auto& observed = *source;
  VirtualFileSystem vfs(std::move(source));
  OpenFileInfo file((test_dir() / "plain.gz").string());
  std::ofstream(file.path) << "plain";
  auto flags = FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT;
  flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
  auto open = [&] { return vfs.OpenFile(file, flags); };
  auto plain = open();
  ASSERT_TRUE(CachedFile::HandleOf(*plain));
  EXPECT_TRUE(CachedFile::HandleOf(*plain)->CacheAllowed());
  char raw[5];
  plain->Read(raw, 5, 0);
  open()->Read(raw, 5, 0);
  EXPECT_EQ(observed.opens, 1);
  file.SetReadCompression(FileCompressionType::GZIP);
  auto compressed = open();
  EXPECT_FALSE(compressed->CanSeek());
  EXPECT_FALSE(CachedFile::HandleOf(*compressed));
  file.SetReadCompression(FileCompressionType::UNCOMPRESSED);
  EXPECT_TRUE(CachedFile::HandleOf(*open())->CacheAllowed());
  EXPECT_EQ(observed.opens, 1);

  file = OpenFileInfo((test_dir() / "compressed.gz").string());
  auto writer = vfs.OpenFile(file, FileFlags::FILE_FLAGS_WRITE |
                                     FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                     FileCompressionType::GZIP);
  char text[] = "hello";
  writer->Write(text, 5);
  writer->Close();
  file.SetReadCompression(FileCompressionType::UNCOMPRESSED);
  open()->Read(raw, 2, 0);
  file.SetReadCompression(FileCompressionType::AUTO_DETECT);
  auto decoded = open();
  EXPECT_FALSE(CachedFile::HandleOf(*decoded));
  char data[5];
  ASSERT_EQ(decoded->Read(data, sizeof(data)), 5);
  EXPECT_EQ(std::string_view(data, sizeof(data)), "hello");
}

TEST_F(FileCompressionTest, SeekabilityThroughCache) {
  class MixedFiles : public LocalFileSystem {
   public:
    std::unique_ptr<FileHandle> OpenFile(
      const std::string& path, FileOpenFlags flags,
      optional_ptr<FileOpener> opener) override {
      auto file = LocalFileSystem::OpenFile(path, flags, opener);
      if (path.ends_with(".stream")) {
        return PipeFileSystem::OpenPipe(QueryContext(), std::move(file));
      }
      return file;
    }
  };
  MixedFiles fs;
  auto regular = (test_dir() / "input.regular").string();
  auto stream = (test_dir() / "input.stream").string();
  std::ofstream(regular) << "abc";
  std::ofstream(stream) << "abc";
  for (auto mode : {CachingMode::NO_CACHING, CachingMode::ALWAYS_CACHE}) {
    FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
    flags.SetCachingMode(mode);
    for (int i = 0; i < 2; ++i) {
      auto file = CachedFile::Open(fs, regular, flags, nullptr);
      auto pipe = CachedFile::Open(fs, stream, flags, nullptr);
      EXPECT_TRUE(file->CanSeek());
      EXPECT_FALSE(pipe->CanSeek());
      file->Seek(1);
      EXPECT_EQ(file->SeekPosition(), 1);
      EXPECT_ANY_THROW(pipe->Seek(1));
      char byte = 0;
      file->Read(&byte, 1, 2);
      EXPECT_EQ(byte, 'c');
      EXPECT_ANY_THROW(pipe->Read(&byte, 1, 2));
      EXPECT_EQ(pipe->Read(&byte, 1), 1);
      EXPECT_EQ(byte, 'a');
    }
  }
}

}  // namespace
