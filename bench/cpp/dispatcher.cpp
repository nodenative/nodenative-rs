// The cost of publish() of the C++ nodenative: the same cases and the same harness as
// crates/nodenative/benches/dispatcher.rs. Built and run by bench/compare.sh.
#include <native/engine/Dispatcher.hpp>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <vector>

using namespace native::engine;

namespace {

struct OrderMsg {
  NN_MSG("trading.Order", 1)
  uint64_t orderId;
  int64_t price;
  uint32_t qty;
  uint32_t _pad0;
};
struct OrderV2Msg {
  NN_MSG("trading.Order", 2)
  uint64_t orderId;
  int64_t price;
  uint32_t qty;
  uint32_t _pad0;
  uint32_t flags;
  uint32_t _pad1;
};
struct UpOrderMsg {
  NN_MSG("trading.UpOrder", 1)
  uint64_t orderId;
  int64_t price;
  uint32_t qty;
  uint32_t _pad0;
};
struct UpOrderV2Msg {
  NN_MSG("trading.UpOrder", 2)
  uint64_t orderId;
  int64_t price;
  uint32_t qty;
  uint32_t _pad0;
  uint32_t flags;
  uint32_t _pad1;
  void upgrade(uint32_t) { flags = 1; }
};
struct Level {
  int64_t price;
  uint32_t qty;
  uint32_t _pad0;
};
struct LevelV2 {
  int64_t price;
  uint32_t qty;
  uint32_t _pad0;
  uint32_t orders;
  uint32_t _pad1;
};
struct Trade {
  int64_t price;
  uint32_t qty;
  uint32_t side;
};
struct BookMsg {
  NN_VMSG("md.Book", 1, (Level, levels), (Trade, trades))
  uint64_t instrumentId;
  uint64_t seq;
};
struct BookV2Msg {
  NN_VMSG("md.Book", 2, (LevelV2, levels), (Trade, trades))
  uint64_t instrumentId;
  uint64_t seq;
  uint64_t flags;
};

// What std::hint::black_box does: the compiler must assume that the value is read, and memory with it
template <typename T> inline void blackBox(const T &value) { asm volatile("" : : "r"(&value) : "memory"); }

struct Node {
  uint64_t sum = 0;
  void onOrder(SymbolId symbol, const OrderMsg &order) { sum += order.orderId + symbol; }
  void onOrderV2(SymbolId symbol, const OrderV2Msg &order) { sum += order.orderId + symbol + order.flags; }
  void onUpOrderV2(SymbolId symbol, const UpOrderV2Msg &order) { sum += order.orderId + symbol + order.flags; }
  void onBook(SymbolId symbol, const BookMsg &book) {
    uint64_t prices = 0;
    for (const Level &level : book.levels()) {
      prices += uint64_t(level.price);
    }
    sum += prices + symbol;
  }
  void onBookV2(SymbolId symbol, const BookV2Msg &book) {
    uint64_t prices = 0;
    for (const LevelV2 &level : book.levels()) {
      prices += uint64_t(level.price);
    }
    sum += prices + symbol;
  }
};

// A node that carries the messages for others (the runtime form): it may be newer than the publisher, and gets its
// messages converted, with upgrade()
template <typename T, void (Node::*Method)(SymbolId, const T &)> void carry(Dispatcher &dispatcher, Node &node) {
  dispatcher.subscribe(
      msgInfo<T>(), MsgSymbols::any(),
      [](void *context, SymbolId symbol, const void *msg) {
        (static_cast<Node *>(context)->*Method)(symbol, *static_cast<const T *>(msg));
      },
      &node);
}

constexpr size_t Samples = 501;
constexpr uint64_t Batch = 20'000;

// Times batches of publish(i), and prints the time of one: the fastest batch, the median and the 99th percentile
// CASE=... runs only the cases that contain the text.
template <typename F> void measure(const char *name, F &&publish) {
  if (const char *only = std::getenv("CASE"); only != nullptr && std::strstr(name, only) == nullptr) {
    return;
  }
  for (uint64_t i = 0; i < Batch * 50; ++i) {
    publish(i);
  }
  std::vector<double> times;
  for (size_t sample = 0; sample < Samples; ++sample) {
    const auto start = std::chrono::steady_clock::now();
    for (uint64_t i = 0; i < Batch; ++i) {
      publish(i);
    }
    const std::chrono::duration<double, std::nano> time = std::chrono::steady_clock::now() - start;
    times.push_back(time.count() / double(Batch));
  }
  std::sort(times.begin(), times.end());
  std::printf("%s\t%.2f\t%.2f\t%.2f\n", name, times[0], times[Samples / 2], times[Samples * 99 / 100]);
}

template <typename T = OrderMsg> void publishOrders(const char *name, const Publisher &publisher) {
  T order{};
  order.price = 100;
  order.qty = 5;
  measure(name, [&](uint64_t i) {
    order.orderId = i;
    blackBox(order);
    const PublishResult result = publisher.publish(i & 63, order);
    blackBox(result);
  });
}

void orders(const char *name, size_t subscribers) {
  Dispatcher dispatcher("Orders", msgInfo<OrderMsg>());
  std::vector<std::unique_ptr<Node>> nodes;
  for (size_t i = 0; i < subscribers; ++i) {
    nodes.push_back(std::make_unique<Node>());
    dispatcher.subscribe<OrderMsg, NoSymbol, &Node::onOrder>(*nodes.back());
  }
  const Publisher publisher = dispatcher.publisher<OrderMsg, NoSymbol>();
  dispatcher.start();
  publishOrders(name, publisher);
  blackBox(nodes);
}

void convertedOrder() {
  Dispatcher dispatcher("Orders", msgInfo<OrderV2Msg>());
  Node node;
  carry<OrderV2Msg, &Node::onOrderV2>(dispatcher, node);
  const Publisher publisher = dispatcher.publisher<OrderMsg, NoSymbol>();
  dispatcher.start();
  publishOrders("order v1 to a v2 subscriber (copy)", publisher);
  blackBox(node);
}

void upgradedOrder() {
  Dispatcher dispatcher("UpOrders", msgInfo<UpOrderV2Msg>());
  Node node;
  carry<UpOrderV2Msg, &Node::onUpOrderV2>(dispatcher, node);
  const Publisher publisher = dispatcher.publisher<UpOrderMsg, NoSymbol>();
  dispatcher.start();
  publishOrders<UpOrderMsg>("order v1 to a v2 subscriber with upgrade() (copy)", publisher);
  blackBox(node);
}

struct ForwardNode : Node {
  Publisher next;
  void onForward(SymbolId symbol, const OrderMsg &order) {
    onOrder(symbol, order);
    next.publish(symbol, order);
  }
};

// Each node publishes what it gets under the next name: feed -> book -> risk -> ...
void chain() {
  Dispatcher first("Orders0", msgInfo<OrderMsg>());
  Dispatcher second("Orders1", msgInfo<OrderMsg>());
  Dispatcher third("Orders2", msgInfo<OrderMsg>());
  ForwardNode a, b;
  Node last;
  const Publisher publisher = first.publisher<OrderMsg, NoSymbol>();
  a.next = second.publisher<OrderMsg, NoSymbol>();
  b.next = third.publisher<OrderMsg, NoSymbol>();
  first.subscribe<OrderMsg, NoSymbol, &ForwardNode::onForward>(a);
  second.subscribe<OrderMsg, NoSymbol, &ForwardNode::onForward>(b);
  third.subscribe<OrderMsg, NoSymbol, &Node::onOrder>(last);
  first.start();
  second.start();
  third.start();
  publishOrders("order through a chain of 3 nodes", publisher);
  blackBox(last);
}

void books(const char *name, bool bothVersions) {
  const uint32_t capacities[] = {64, 256};
  Dispatcher dispatcher("Book", msgInfo<BookV2Msg>(), capacities);
  Node node;
  dispatcher.subscribe<BookMsg, NoSymbol, &Node::onBook>(node);
  if (bothVersions) {
    carry<BookV2Msg, &Node::onBookV2>(dispatcher, node);
  }
  const Publisher publisher = dispatcher.publisher<BookMsg, NoSymbol>();
  dispatcher.start();
  MsgBuffer<BookMsg> book(64, 256);
  for (int64_t price = 0; price < 10; ++price) {
    Level *level = book->levels().push();
    level->price = price;
    level->qty = 1;
  }
  measure(name, [&](uint64_t i) {
    book->seq = i;
    blackBox(*book);
    const PublishResult result = publisher.publish(i & 63, *book);
    blackBox(result);
  });
  blackBox(node);
}

} // namespace

int main() {
  orders("order, no subscriber", 0);
  orders("order, 1 subscriber", 1);
  orders("order, 4 subscribers", 4);
  orders("order, 16 subscribers", 16);
  chain();
  convertedOrder();
  upgradedOrder();
  books("book of 10 levels, 1 subscriber", false);
  books("book v1, a v1 and a v2 subscriber (copy)", true);
}
