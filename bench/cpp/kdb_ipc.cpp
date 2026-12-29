// The IPC of kdb+ without a socket in the C++ nodenative (src/engine/KdbIpc.cpp), in nanoseconds per row: the same
// cases and the same harness as crates/kdb/benches/kdb_ipc.rs, as its samples/kdb_ipc_benchmark.cpp. Built and run by
// bench/compare.sh.
#include "engine/KdbIpc.hpp" // internal: in src

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

using namespace native::engine::kdb;

namespace {

struct Trade {
  int64_t time; ///< nanoseconds since 2000-01-01
  std::string_view sym;
  double price;
  int64_t size;
};

constexpr std::string_view Syms[] = {"AAPL", "MSFT", "IBM", "GOOG", "AMZN", "META", "NVDA", "TSLA"};
constexpr size_t RowsPerSample = 1 << 16; // each sample writes or reads as many batches as make these rows
constexpr int Samples = 25;
using Clock = std::chrono::steady_clock;

template <typename T> void keep(const T &value) { asm volatile("" : : "r"(&value) : "memory"); }

std::vector<Trade> trades(size_t count) {
  std::vector<Trade> rows;
  uint64_t state = 1;
  for (size_t i = 0; i < count; ++i) {
    state = state * 6364136223846793005u + 1442695040888963407u;
    rows.push_back({851558400000000000 + int64_t(i) * 1237, Syms[state >> 61], 100 + double(state >> 54) / 64,
                    int64_t(state >> 57) * 100});
  }
  return rows;
}

/// A column of count strings, as a subscriber gets the notes of orders: ("order-0"; "order-7919"; ...)
void strings(std::string &out, size_t count) {
  out.clear();
  Writer writer(out);
  writer.begin(MessageType::Async);
  writer.list(uint32_t(count));
  for (size_t i = 0; i < count; ++i) {
    writer.chars("order-" + std::to_string(i * 7919));
  }
  writer.end();
}

/// .u.upd[`trade; (time; sym; price; size)]
void write(std::string &out, std::span<const Trade> rows) {
  out.clear();
  Writer writer(out);
  writer.begin(MessageType::Async);
  writer.list(3);
  writer.chars(".u.upd");
  writer.symbol("trade");
  writer.list(4);
  const auto count = uint32_t(rows.size());
  std::byte *times = writer.vector(Type::Timestamp, count);
  for (uint32_t i = 0; i < count; ++i) {
    std::memcpy(times + 8 * i, &rows[i].time, 8);
  }
  writer.symbols(count);
  for (const Trade &row : rows) {
    writer.symbolItem(row.sym);
  }
  std::byte *prices = writer.vector(Type::Float, count);
  for (uint32_t i = 0; i < count; ++i) {
    std::memcpy(prices + 8 * i, &rows[i].price, 8);
  }
  std::byte *sizes = writer.vector(Type::Long, count);
  for (uint32_t i = 0; i < count; ++i) {
    std::memcpy(sizes + 8 * i, &rows[i].size, 8);
  }
  writer.end();
}

/// Every value of the columns, summed so that the compiler keeps the reads
int64_t read(std::span<const std::byte> message) {
  const Object update = readMessage(message);
  const Object columns = update.objects()[2];
  auto column = columns.objects().begin();
  uint64_t sum = 0;
  for (uint32_t i = 0; i < column->size(); ++i) {
    sum += uint64_t(column->at<int64_t>(i));
  }
  ++column;
  for (const std::string_view sym : column->symbols()) {
    sum += sym.size();
  }
  ++column;
  for (uint32_t i = 0; i < column->size(); ++i) {
    sum += uint64_t(int64_t(column->at<double>(i)));
  }
  ++column;
  for (uint32_t i = 0; i < column->size(); ++i) {
    sum += uint64_t(column->at<int64_t>(i));
  }
  return int64_t(sum);
}

template <typename F> void measure(const std::string &name, F sample) {
  const char *only = std::getenv("CASE");
  if (only != nullptr && name.find(only) == std::string::npos) {
    return;
  }
  sample(); // warm up
  std::vector<double> times;
  for (int i = 0; i < Samples; ++i) {
    times.push_back(sample());
  }
  std::ranges::sort(times);
  std::printf("%s\t%.2f\t%.2f\t%.2f\n", name.c_str(), times[0], times[Samples / 2], times[Samples * 99 / 100]);
}

/// The time of f for each row of batches batches of rows
template <typename F> double perRow(size_t batches, size_t rows, F f) {
  const auto start = Clock::now();
  for (size_t i = 0; i < batches; ++i) {
    f();
  }
  const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
  return double(elapsed) / double(batches * rows);
}

std::span<const std::byte> bytesOf(const std::string &bytes) { return std::as_bytes(std::span(bytes)); }

} // namespace

int main() {
  const std::vector<Trade> rows = trades(4096);
  std::string message;
  for (const size_t size : {size_t(1), size_t(16), size_t(256), size_t(4096)}) {
    const std::span<const Trade> batch(rows.data(), size);
    const size_t batches = RowsPerSample / size;
    write(message, batch);
    measure("write " + std::to_string(size), [&] {
      return perRow(batches, size, [&] {
        keep(batch);
        write(message, batch);
      });
    });
    measure("check " + std::to_string(size), [&] {
      return perRow(batches, size, [&] {
        keep(message);
        const uint32_t count = readMessage(bytesOf(message)).size();
        keep(count);
      });
    });
    measure("read " + std::to_string(size), [&] {
      return perRow(batches, size, [&] {
        keep(message);
        const int64_t sum = read(bytesOf(message));
        keep(sum);
      });
    });
  }

  write(message, rows);
  std::string compressed;
  if (!compress(bytesOf(message), compressed)) {
    std::fprintf(stderr, "the batch doesn't compress to half\n");
    return 1;
  }
  std::string other;
  const size_t batches = RowsPerSample / 4096;
  measure("compress 4096", [&] {
    return perRow(batches, 4096, [&] {
      keep(message);
      const bool done = compress(bytesOf(message), other);
      keep(done);
    });
  });
  measure("uncompress 4096", [&] {
    return perRow(batches, 4096, [&] {
      keep(compressed);
      uncompress(bytesOf(compressed), other, message.size());
    });
  });
  uncompress(bytesOf(compressed), other, message.size());
  if (other != message) {
    std::fprintf(stderr, "the batch expands to other bytes\n");
    return 1;
  }

  strings(message, 4096);
  measure("check strings 4096", [&] {
    return perRow(batches, 4096, [&] {
      keep(message);
      const uint32_t count = readMessage(bytesOf(message)).size();
      keep(count);
    });
  });
}
