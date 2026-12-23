// The cost of a cycle that reads each of its cells `reads` times, with the LvcCycleCache and LvcCycleTransform of the
// C++ nodenative: the same cases and the same harness as crates/channel/benches/lvc_cycle.rs. Built and run by
// BENCHES=lvc_cycle bench/compare.sh.
#include <native/util/LvcCycleCache.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using native::util::LastValueCache;
using native::util::LvcCycleCache;

namespace {

constexpr uint32_t Copies = 2;
constexpr uint32_t Reads = 1 << 16; // of a sample, whatever the cells and the reads of a cycle
using Clock = std::chrono::steady_clock;

template <typename T> void keep(T &value) { asm volatile("" : : "r"(&value) : "memory"); }

enum class Method { Direct, Cycle, Transform };

bool wanted(const std::string &name) {
  const char *only = std::getenv("CASE");
  return only == nullptr || name.find(only) != std::string::npos;
}

template <typename F> void measure(const std::string &name, int samples, F sample) {
  sample(); // warm up
  std::vector<double> times;
  for (int i = 0; i < samples; ++i) {
    times.push_back(sample());
  }
  std::ranges::sort(times);
  std::printf("%s\t%.2f\t%.2f\t%.2f\n", name.c_str(), times[0], times[samples / 2], times[samples * 99 / 100]);
}

// The next cell, without a division: it would take longer than a write
inline uint32_t next(uint32_t &cell, uint32_t cells) {
  const uint32_t at = cell;
  cell = at + 1 == cells ? 0 : at + 1;
  return at;
}

// A quote of Size bytes: its bid and ask, then zeros (timestamps, status...)
template <uint32_t Size> struct Quote {
  double bid, ask;
  uint64_t rest[Size / 8 - 2];
};

template <uint32_t Size> Quote<Size> quote(double bid) {
  Quote<Size> q{};
  q.bid = bid;
  q.ask = bid + 1;
  return q;
}

struct Sides {
  double bid, ask;
};

// One cycle of each method, in a function of its own, as in Rust: inlined into the lambda of a case, the registers
// given to its loop would depend on the rest of the lambda

// mid: reads keep the mid of the quote, else its first word
template <uint32_t Size>
[[gnu::noinline]] uint64_t direct(const LastValueCache::Subscriber &in, uint32_t cells, bool mid, uint32_t reads) {
  uint64_t kept = 0;
  Quote<Size> buffer;
  for (uint32_t m = 0; m < reads; ++m) {
    for (uint32_t cell = 0; cell < cells; ++cell) {
      in.read(cell, &buffer, Size);
      kept ^= mid ? std::bit_cast<uint64_t>((buffer.bid + buffer.ask) / 2) : std::bit_cast<uint64_t>(buffer.bid);
    }
  }
  return kept;
}

[[gnu::noinline]] uint64_t cycled(LvcCycleCache &quotes, uint32_t cells, bool mid, uint32_t reads) {
  uint64_t kept = 0;
  auto cycle = quotes.begin();
  for (uint32_t m = 0; m < reads; ++m) {
    for (uint32_t cell = 0; cell < cells; ++cell) {
      if (mid) {
        const Sides &sides = cycle.get<Sides>(cell);
        kept ^= std::bit_cast<uint64_t>((sides.bid + sides.ask) / 2);
      } else {
        kept ^= cycle.get<uint64_t>(cell);
      }
    }
  }
  return kept;
}

template <class Transform> [[gnu::noinline]] uint64_t transformed(Transform &mids, uint32_t cells, uint32_t reads) {
  uint64_t kept = 0;
  auto cycle = mids.begin();
  for (uint32_t m = 0; m < reads; ++m) {
    for (uint32_t cell = 0; cell < cells; ++cell) {
      kept ^= std::bit_cast<uint64_t>(cycle.get(cell));
    }
  }
  return kept;
}

// mid: reads keep the mid of the quote, else its first word
template <uint32_t Size> void run(uint32_t cells, bool mid, uint32_t reads, bool busy, Method method) {
  using Q = Quote<Size>;
  static const char *methods[] = {"direct", "cycle", "transform"};
  const std::string state = busy ? "busy" : "idle";
  const std::string name = mid ? std::to_string(cells) + " quotes, mid " + std::to_string(reads) + "x, " + state +
                                     ": " + methods[int(method)]
                               : std::to_string(cells) + " cells of " + std::to_string(Size) + " B, " +
                                     std::to_string(reads) + "x, " + state + ": " + methods[int(method)];
  if (!wanted(name)) {
    return;
  }
  LastValueCache cache("bench", cells, Size, Copies);
  LastValueCache::Publisher writer = cache.addPublisher("w");
  LastValueCache::Subscriber in = cache.addSubscriber("r");
  LvcCycleCache quotes(cache.addSubscriber("cycle"));
  auto mids = native::util::lvcCycleTransform<Q>(cache.addSubscriber("transform"),
                                                 [](const Q &q) { return (q.bid + q.ask) / 2; });
  cache.start();
  for (uint32_t cell = 0; cell < cells; ++cell) {
    writer.publish(cell, quote<Size>(double(cell)));
  }
  // On a line of their own: the writer loads stop after each write, and the reader writes next to it otherwise
  alignas(native::util::CacheLineSize) std::atomic<bool> stop{false};
  alignas(native::util::CacheLineSize) std::atomic<bool> started{false};
  std::thread busyWriter;
  if (busy) {
    busyWriter = std::thread([&] {
      started.store(true, std::memory_order_release);
      uint64_t n = 0;
      uint32_t cell = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        writer.publish(next(cell, cells), quote<Size>(double(n)));
        ++n;
      }
    });
    while (!started.load(std::memory_order_acquire)) {
    }
  }
  const uint32_t cycles = std::max(1u, Reads / (cells * reads));
  measure(name, 101, [&] {
    uint64_t kept = 0;
    const auto start = Clock::now();
    for (uint32_t c = 0; c < cycles; ++c) {
      switch (method) {
      case Method::Direct:
        kept ^= direct<Size>(in, cells, mid, reads);
        break;
      case Method::Cycle:
        kept ^= cycled(quotes, cells, mid, reads);
        break;
      case Method::Transform:
        kept ^= transformed(mids, cells, reads);
        break;
      }
    }
    const double time =
        double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) / double(cycles);
    keep(kept);
    return time;
  });
  stop.store(true, std::memory_order_relaxed);
  if (busyWriter.joinable()) {
    busyWriter.join();
  }
}

} // namespace

int main() {
  for (const bool busy : {false, true}) {
    for (const uint32_t reads : {1u, 2u, 8u}) {
      for (const Method method : {Method::Direct, Method::Cycle}) {
        run<32>(16, false, reads, busy, method);
      }
    }
  }
  for (const bool busy : {false, true}) {
    for (const uint32_t reads : {1u, 2u, 8u}) {
      for (const Method method : {Method::Direct, Method::Cycle}) {
        run<256>(16, false, reads, busy, method);
      }
    }
  }
  for (const bool busy : {false, true}) {
    for (const uint32_t reads : {1u, 4u}) {
      for (const Method method : {Method::Direct, Method::Cycle, Method::Transform}) {
        run<64>(4096, true, reads, busy, method);
      }
    }
  }
}
