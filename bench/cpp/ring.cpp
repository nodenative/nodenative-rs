// The cost of a frame through the Disruptor of the C++ nodenative: the same cases and the same harness as
// crates/channel/benches/ring.rs. Built and run by bench/compare.sh ring.
//
// With -DNN_RING_SLOTS, the Disruptor uses its ring of slots also for one publisher and one subscriber, instead of its
// SpscRing: start() with memory of its own takes the slots. See bench/README.md.
#include <native/util/Disruptor.hpp>

#include <algorithm>
#include <array>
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

using native::util::Disruptor;
using native::util::Frame;

namespace {

constexpr uint32_t Slots = 1024;
constexpr uint32_t Size = 32;
using Clock = std::chrono::steady_clock;

template <typename T> void keep(T &value) { asm volatile("" : : "r"(&value) : "memory"); }

struct Ring {
  Ring(int publishers, int subscribers) : ring("ring", Slots, Size) {
    for (int i = 0; i < publishers; ++i) {
      p.push_back(ring.addPublisher("p" + std::to_string(i)));
    }
    for (int i = 0; i < subscribers; ++i) {
      s.push_back(ring.addSubscriber("s" + std::to_string(i)));
    }
#ifdef NN_RING_SLOTS
    memory.reset(static_cast<std::byte *>(std::aligned_alloc(128, (ring.memoryBytes() + 127) / 128 * 128)));
    ring.start(memory.get());
#else
    ring.start();
#endif
  }
#ifdef NN_RING_SLOTS
  struct Free {
    void operator()(std::byte *bytes) const { std::free(bytes); }
  };
  std::unique_ptr<std::byte, Free> memory; // before the ring, which uses it until it is gone
#endif
  Disruptor ring;
  std::vector<Disruptor::Publisher> p;
  std::vector<Disruptor::Subscriber> s;
};

inline void publish(Disruptor::Publisher &publisher, uint64_t value) {
  std::array<uint64_t, Size / 8> frame;
  frame.fill(value);
  keep(frame);
  void *out = publisher.claim(1, Size);
  std::memcpy(out, frame.data(), Size);
  publisher.commit();
}

inline uint32_t poll(Disruptor::Subscriber &subscriber, uint64_t &sum) {
  return subscriber.poll([&](const Frame &frame) {
    uint64_t value;
    std::memcpy(&value, frame.data, 8);
    sum += value;
  });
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

double since(Clock::time_point start, uint64_t count) {
  return double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) / double(count);
}

void oneThread(const char *name, uint64_t batch) {
  Ring ring(1, 1);
  uint64_t sum = 0;
  measure(name, 201, [&] {
    const auto start = Clock::now();
    for (uint64_t i = 0; i < 200'000 / batch; ++i) {
      for (uint64_t value = 0; value < batch; ++value) {
        publish(ring.p[0], value);
      }
      poll(ring.s[0], sum);
    }
    return since(start, 200'000);
  });
  keep(sum);
}

void throughput(const char *name, int publishers, int subscribers) {
  constexpr uint64_t Frames = 3'000'000;
  measure(name, 21, [&] {
    Ring ring(publishers, subscribers);
    std::barrier ready(publishers + subscribers + 1);
    std::vector<std::thread> writers, readers;
    for (auto &publisher : ring.p) {
      writers.emplace_back([&ready, &publisher, publishers] {
        ready.arrive_and_wait();
        for (uint64_t value = 0; value < Frames / uint64_t(publishers); ++value) {
          publish(publisher, value);
        }
      });
    }
    for (auto &subscriber : ring.s) {
      readers.emplace_back([&ready, &subscriber] {
        ready.arrive_and_wait();
        uint64_t left = Frames, sum = 0;
        while (left > 0) {
          const uint32_t taken = poll(subscriber, sum);
          if (taken == 0) {
            native::util::cpuRelax();
          }
          left -= taken;
        }
        keep(sum);
      });
    }
    ready.arrive_and_wait();
    const auto start = Clock::now();
    for (auto &reader : readers) {
      reader.join();
    }
    const double time = since(start, Frames);
    for (auto &writer : writers) {
      writer.join();
    }
    return time;
  });
}

void roundTrip() {
  constexpr uint64_t Trips = 200'000;
  measure("round trip between 2 threads", 41, [&] {
    Ring there(1, 1), back(1, 1);
    std::thread other([&] {
      uint64_t sum = 0;
      for (uint64_t value = 0; value < Trips; ++value) {
        while (poll(there.s[0], sum) == 0) {
          native::util::cpuRelax();
        }
        publish(back.p[0], value);
      }
      keep(sum);
    });
    uint64_t sum = 0;
    const auto start = Clock::now();
    for (uint64_t value = 0; value < Trips; ++value) {
      publish(there.p[0], value);
      while (poll(back.s[0], sum) == 0) {
        native::util::cpuRelax();
      }
    }
    const double time = since(start, Trips);
    other.join();
    keep(sum);
    return time;
  });
}

} // namespace

int main() {
  oneThread("publish and poll on 1 thread, 1 by 1", 1);
  oneThread("publish and poll on 1 thread, 100 by 100", 100);
  roundTrip();
  throughput("1 publisher, 1 subscriber", 1, 1);
  throughput("1 publisher, 3 subscribers", 1, 3);
  throughput("3 publishers, 1 subscriber", 3, 1);
}
