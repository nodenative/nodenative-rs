// Push against pull, for a calculation that runs in cycles and uses the mid price of quotes of 64 bytes, with the
// LvcLocal, LvcCycleTransform and Disruptor of the C++ nodenative: the same cases and the same harness as
// crates/channel/benches/lvc_local.rs. Built and run by BENCHES=lvc_local bench/compare.sh.
#include <native/util/Disruptor.hpp>
#include <native/util/LvcCycleCache.hpp>
#include <native/util/LvcLocal.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

using native::util::Disruptor;
using native::util::Frame;
using native::util::LastValueCache;
using native::util::LvcLocal;

namespace {

constexpr uint32_t Copies = 2;
constexpr uint32_t RingSlots = 1024;
constexpr uint32_t Reads = 1 << 16; // of a sample, whatever the cells and the reads of a cycle
constexpr auto SparsePeriod = std::chrono::microseconds(1); // between two quotes of the sparse writer
using Clock = std::chrono::steady_clock;

template <typename T> void keep(T &value) { asm volatile("" : : "r"(&value) : "memory"); }

enum class Writer { Idle, Sparse, Busy };
enum class Method { Pull, Push };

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

// A quote: its bid and ask, then zeros (timestamps, status...)
struct Quote {
  double bid, ask;
  uint64_t rest[6];
};
static_assert(sizeof(Quote) == 64);

Quote quote(double bid) {
  Quote q{};
  q.bid = bid;
  q.ask = bid + 1;
  return q;
}

double midOf(const Quote &q) { return (q.bid + q.ask) / 2; }

// One cycle of each method, in a function of its own, as in Rust

template <class Transform> [[gnu::noinline]] uint64_t pulled(Transform &mids, uint32_t cells, uint32_t reads) {
  uint64_t kept = 0;
  auto cycle = mids.begin();
  for (uint32_t m = 0; m < reads; ++m) {
    for (uint32_t cell = 0; cell < cells; ++cell) {
      kept ^= std::bit_cast<uint64_t>(cycle.get(cell));
    }
  }
  return kept;
}

[[gnu::noinline]] uint64_t pushed(Disruptor::Subscriber &ring, LvcLocal<double> &mids, uint32_t cells, uint32_t reads,
                                  uint64_t &handled) {
  handled += ring.poll([&](const Frame &frame) {
    Quote q;
    std::memcpy(&q, frame.data, sizeof(q));
    mids.set(frame.type, midOf(q));
  });
  uint64_t kept = 0;
  for (uint32_t m = 0; m < reads; ++m) {
    for (uint32_t cell = 0; cell < cells; ++cell) {
      kept ^= std::bit_cast<uint64_t>(mids.get(cell));
    }
  }
  return kept;
}

// The writer's loop: publish(cell, quote) returns false when it should stop (a Disruptor's writer, waiting for room).
// Returns the quotes it published.
template <typename Publish>
uint64_t writeLoop(uint32_t cells, Writer writer, const std::atomic<bool> &stop, Publish publish) {
  uint64_t n = 0;
  uint32_t cell = 0;
  auto at = Clock::now();
  while (!stop.load(std::memory_order_relaxed)) {
    if (!publish(next(cell, cells), quote(double(n)))) {
      break;
    }
    ++n;
    if (writer == Writer::Sparse) {
      at += SparsePeriod;
      while (Clock::now() < at && !stop.load(std::memory_order_relaxed)) {
        native::util::cpuRelax();
      }
    }
  }
  return n;
}

void run(uint32_t cells, uint32_t reads, Writer writerKind, Method method) {
  static const char *writers[] = {"idle", "sparse", "busy"};
  const std::string name = std::to_string(cells) + " quotes, mid " + std::to_string(reads) + "x, " +
                           writers[int(writerKind)] + (method == Method::Pull ? ": pull" : ": push");
  if (!wanted(name)) {
    return;
  }
  LastValueCache cache("quotes", cells, sizeof(Quote), Copies);
  LastValueCache::Publisher lvcOut = cache.addPublisher("w");
  auto mids =
      native::util::lvcCycleTransform<Quote>(cache.addSubscriber("pull"), [](const Quote &q) { return midOf(q); });
  cache.start();
  Disruptor ring("quotes", RingSlots, sizeof(Quote));
  Disruptor::Publisher ringOut = ring.addPublisher("w");
  Disruptor::Subscriber ringIn = ring.addSubscriber("push");
  ring.start();
  LvcLocal<double> local(cells);

  // Every cell once, before the clock
  uint64_t handled = 0;
  for (uint32_t cell = 0; cell < cells; ++cell) {
    if (method == Method::Pull) {
      lvcOut.publish(cell, quote(double(cell)));
    } else {
      ringOut.publish(cell, quote(double(cell)));
      if (cell % (RingSlots / 2) == RingSlots / 2 - 1) {
        pushed(ringIn, local, 0, 0, handled);
      }
    }
  }
  pushed(ringIn, local, 0, 0, handled);
  handled = 0;

  // On a line of their own: the writer loads stop in its loop, and the reader writes next to it otherwise
  alignas(native::util::CacheLineSize) std::atomic<bool> stop{false};
  alignas(native::util::CacheLineSize) std::atomic<bool> started{false};
  std::atomic<uint64_t> writes{0}, writeTime{0};
  std::thread writer;
  if (writerKind != Writer::Idle) {
    writer = std::thread([&] {
      started.store(true, std::memory_order_release);
      const auto start = Clock::now();
      uint64_t n;
      if (method == Method::Pull) {
        n = writeLoop(cells, writerKind, stop, [&](uint32_t cell, const Quote &q) {
          lvcOut.publish(cell, q);
          return true;
        });
      } else {
        n = writeLoop(cells, writerKind, stop, [&](uint32_t cell, const Quote &q) {
          while (!ringOut.tryPublish(cell, q)) {
            if (stop.load(std::memory_order_relaxed)) {
              return false;
            }
            native::util::cpuRelax();
          }
          return true;
        });
      }
      writeTime.store(uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()),
                      std::memory_order_relaxed);
      writes.store(n, std::memory_order_relaxed);
    });
    while (!started.load(std::memory_order_acquire)) {
    }
  }
  const uint32_t cycles = std::max(1u, Reads / (cells * reads));
  uint64_t allCycles = 0;
  measure(name, 101, [&] {
    uint64_t kept = 0;
    const auto start = Clock::now();
    for (uint32_t c = 0; c < cycles; ++c) {
      kept ^= method == Method::Pull ? pulled(mids, cells, reads) : pushed(ringIn, local, cells, reads, handled);
    }
    const double time =
        double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) / double(cycles);
    keep(kept);
    allCycles += cycles;
    return time;
  });
  stop.store(true, std::memory_order_relaxed);
  if (writer.joinable()) {
    writer.join();
  }
  const double perCycle = double(handled) / double(allCycles);
  const double mpub = double(writes.load()) * 1000.0 / double(std::max<uint64_t>(writeTime.load(), 1));
  std::fprintf(stderr, "# c++ %s: %.1f quotes per cycle, writer %.1f Mpub/s\n", name.c_str(), perCycle, mpub);
}

} // namespace

int main() {
  for (const uint32_t cells : {16u, 4096u}) {
    for (const Writer writer : {Writer::Idle, Writer::Sparse, Writer::Busy}) {
      for (const uint32_t reads : {1u, 4u}) {
        for (const Method method : {Method::Pull, Method::Push}) {
          run(cells, reads, writer, method);
        }
      }
    }
  }
}
