// The cost of a write and a read of the LastValueCache of the C++ nodenative: the same cases and the same harness as
// crates/channel/benches/lvc.rs. Built and run by bench/compare.sh lvc.
#include <native/util/LastValueCache.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using native::util::LastValueCache;

namespace {

constexpr uint32_t Size = 32;
constexpr uint32_t Copies = 2;
constexpr uint64_t Operations = 100'000;
using Clock = std::chrono::steady_clock;

template <typename T> void keep(T &value) { asm volatile("" : : "r"(&value) : "memory"); }

struct Cache {
  Cache(uint32_t cells, int writers) : cache("lvc", cells, Size, Copies) {
    for (int i = 0; i < writers; ++i) {
      w.push_back(cache.addPublisher("w" + std::to_string(i)));
    }
    r = std::make_unique<LastValueCache::Subscriber>(cache.addSubscriber("r"));
    cache.start();
  }
  LastValueCache cache;
  std::vector<LastValueCache::Publisher> w;
  std::unique_ptr<LastValueCache::Subscriber> r;
};

inline void write(LastValueCache::Publisher &writer, uint32_t cell, uint64_t value) {
  std::array<uint64_t, Size / 8> words;
  words.fill(value);
  keep(words);
  writer.publish(cell, words.data(), Size);
}

inline void read(const LastValueCache::Subscriber &reader, uint32_t cell, uint64_t &sum) {
  std::array<std::byte, Size> out;
  const auto value = reader.read(cell, out.data(), Size);
  uint64_t first;
  std::memcpy(&first, out.data(), 8);
  sum += value.version + first;
}

template <typename F> void measure(const char *name, int samples, F sample) {
  const char *only = std::getenv("CASE");
  if (only != nullptr && std::string_view(name).find(only) == std::string_view::npos) {
    return;
  }
  sample(); // warm up
  std::vector<double> times;
  for (int i = 0; i < samples; ++i) {
    times.push_back(sample());
  }
  std::ranges::sort(times);
  std::printf("%s\t%.2f\t%.2f\t%.2f\n", name, times[0], times[samples / 2], times[samples * 99 / 100]);
}

double perOperation(Clock::time_point start) {
  return double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) /
         double(Operations);
}

// The next cell, without a division: it would take longer than a write
inline uint32_t next(uint32_t &cell, uint32_t cells) {
  const uint32_t at = cell;
  cell = at + 1 == cells ? 0 : at + 1;
  return at;
}

void oneThread() {
  Cache c(1000, 1);
  measure("write a cell", 101, [&] {
    const auto start = Clock::now();
    for (uint64_t value = 0; value < Operations; ++value) {
      write(c.w[0], 7, value);
    }
    return perOperation(start);
  });
  write(c.w[0], 7, 1); // also when CASE skips the writes
  uint64_t sum = 0;
  measure("read a cell", 101, [&] {
    const auto start = Clock::now();
    for (uint64_t i = 0; i < Operations; ++i) {
      read(*c.r, 7, sum);
    }
    return perOperation(start);
  });
  measure("write 1000 cells in turn", 101, [&] {
    const auto start = Clock::now();
    uint32_t cell = 0;
    for (uint64_t value = 0; value < Operations; ++value) {
      write(c.w[0], next(cell, 1000), value);
    }
    return perOperation(start);
  });
  keep(sum);
}

void manyCells() {
  constexpr uint32_t Cells = 10'000;
  Cache c(Cells, 1);
  for (uint32_t cell = 0; cell < Cells; ++cell) {
    write(c.w[0], cell, cell);
  }
  uint64_t sum = 0;
  measure("read 10000 cells in turn", 101, [&] {
    const auto start = Clock::now();
    uint32_t cell = 0;
    for (uint64_t i = 0; i < Operations; ++i) {
      read(*c.r, next(cell, Cells), sum);
    }
    return perOperation(start);
  });
  keep(sum);
}

void contended(const char *name, uint32_t cells, int writers, int readers, bool timeWrites) {
  measure(name, 41, [&] {
    Cache c(cells, writers);
    std::barrier ready(writers + readers + 1);
    std::atomic<bool> done{false};
    std::vector<std::thread> timed, others;
    const auto count = [&](bool writer) { return writer == timeWrites ? Operations : UINT64_MAX; };
    for (auto &writer : c.w) {
      (timeWrites ? timed : others).emplace_back([&, cells, n = count(true)] {
        ready.arrive_and_wait();
        uint32_t cell = 0;
        for (uint64_t value = 0; value < n && !done.load(std::memory_order_relaxed); ++value) {
          write(writer, next(cell, cells), value);
        }
      });
    }
    for (int reader = 0; reader < readers; ++reader) {
      (timeWrites ? others : timed).emplace_back([&, reader, cells, n = count(false)] {
        ready.arrive_and_wait();
        uint64_t sum = 0;
        uint32_t cell = uint32_t(reader) % cells;
        for (uint64_t i = 0; i < n && !done.load(std::memory_order_relaxed); ++i) {
          read(*c.r, next(cell, cells), sum);
        }
        keep(sum);
      });
    }
    ready.arrive_and_wait();
    const auto start = Clock::now();
    for (auto &thread : timed) {
      thread.join();
    }
    const double time = perOperation(start);
    done = true;
    for (auto &thread : others) {
      thread.join();
    }
    return time;
  });
}

} // namespace

int main() {
  oneThread();
  manyCells();
  contended("read a cell that another thread writes", 1, 1, 1, false);
  contended("4 readers, 1 writer, 100 cells", 100, 1, 4, false);
  contended("write a cell that 3 threads read", 1, 1, 3, true);
  contended("3 writers of 1 cell", 1, 3, 0, true);
}
