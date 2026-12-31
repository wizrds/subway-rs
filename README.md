# Subway

Subway is a thin, backend-agnostic abstraction over publish/subscribe messaging in Rust.

## Quick Start

Add the git repo to your `Cargo.toml`:

```toml
[dependencies]
subway = { git = "https://github.com/wizrds/subway-rs", tag = "0.1.0" }
```

## Usage

The library is built from a small number of pieces that fit together in one
direction: a `Bus` wraps a `Transport`, a `Bus` hands out a `Topic`, and a
`Topic` produces a `Subscription`. Everything else is codecs and backends.

### The Bus

A `Bus` is the entry point. It owns a shared, reference-counted handle to a
`Transport`, the pluggable backend that actually moves bytes between publishers
and subscribers. Construct a `Bus` by handing it a concrete transport:

```rust
use subway::{memory::InMemoryTransport, prelude::*};

let bus = Bus::new(InMemoryTransport::new());
```

`Bus` is cheap to clone. Cloning it clones the internal `Arc`, not the
transport, so every clone talks to the same backend. Clone it freely and move
the clones into tasks, handlers, or application state.

If you already hold an `Arc<dyn Transport>`, build the `Bus` directly from it
with `Bus::from_arc` instead of `Bus::new`. This is useful when the same
transport instance is shared with code that predates the `Bus`.

### Topics

A `Topic<M, C>` is a typed handle to a single topic key. It carries two type
parameters:

- `M` is the message type published and received on that key.
- `C` is the `Codec` used to encode and decode `M`, defaulting to `Json`.

Ask the `Bus` for a topic by key. The turbofish names the message type, and the
codec defaults to `Json`:

```rust
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct OrderPlaced {
    order_id: u64,
    total_cents: u64,
}

let orders = bus.topic::<OrderPlaced>("orders");
```

Like `Bus`, a `Topic` is cheap to clone and holds no exclusive resource. It is a
lightweight description of "messages of type `M` on this key, encoded with this
codec." Nothing is allocated on the backend until you publish or subscribe.

To select a non-default codec, use `topic_with` and name both type parameters:

```rust
let orders = bus.topic_with::<OrderPlaced, Json>("orders");
```

### Publishing

Publishing encodes a message with the topic's codec and hands the bytes to the
transport, which delivers a copy to every current subscriber of that key:

```rust
orders
    .publish(&OrderPlaced {
        order_id: 1,
        total_cents: 4999,
    })
    .await?;
```

Delivery is fan-out, not work queueing. Every subscriber receives its own copy
of every message; messages are not distributed round-robin across subscribers.

A publish with no subscribers is not an error and returns `Ok(())`. Subscriptions
are live only, so nobody receives that message later. Publishers never wait for a
subscriber to appear.

By default every publish is encoded and handed to the transport, whether or not
anyone is subscribed. When messages are large or a topic usually has no
subscribers, `when_subscribed` skips that work:

```rust
let orders = bus
    .topic::<OrderPlaced>("orders")
    .when_subscribed();
```

The handle asks the transport for the subscriber count before each publish. On
Redis that is a network round trip, so use it where it saves more than it costs.
`subscriber_count` returns the same number directly.

### Subscribing

Subscribing returns a `Subscription<M, C>`, which implements
`futures::Stream` with an item type of `Result<M, Error>`. Drive it like any
other stream:

```rust
use futures::StreamExt;

let mut subscription = orders.subscribe().await?;

while let Some(message) = subscription.next().await {
    match message {
        Ok(order) => println!("received order {}", order.order_id),
        Err(Error::Lagged(skipped)) => println!("missed {skipped} orders"),
        Err(Error::Interrupted) => println!("may have missed orders"),
        Err(error) => println!("received an unreadable order: {error}"),
    }
}
```

Two properties of the stream are worth stating directly.

First, a subscription is live only. It yields messages published after it was
created. There is no backlog, no history, and no replay of anything that
happened before the call to `subscribe` returned. Create the subscription
before the publishes you intend to observe.

Second, each item is a `Result`, and an `Err` does not end the stream:

| Error | Meaning |
|---|---|
| `Error::Serialization` | A message could not be decoded. |
| `Error::Lagged(n)` | This subscriber fell behind and `n` messages were skipped. |
| `Error::Interrupted` | The transport reconnected and may have missed messages. |

After `Lagged` or `Interrupted`, a subscriber that mirrors state kept elsewhere
should load that state again. The subscription is already active at that point, so
nothing published during the reload is missed. Using `?` on an item stops at the
first error, so match on it when the subscription should continue.

A subscription releases its backend resource when it is dropped. Hold it for as
long as you want to receive messages, and drop it to unsubscribe. It also ends when
the last handle to its `Bus` is dropped.

### Putting it together

The following program wires an in-memory bus end to end, subscribes, publishes,
and reads the message back:

```rust
use futures::stream::TryStreamExt;
use serde::{Deserialize, Serialize};
use subway::{memory::InMemoryTransport, prelude::*};

#[derive(Serialize, Deserialize)]
struct OrderPlaced {
    order_id: u64,
    total_cents: u64,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let bus = Bus::new(InMemoryTransport::new());

    let orders = bus.topic::<OrderPlaced>("orders");
    let mut subscription = orders.subscribe().await?;

    orders
        .publish(&OrderPlaced {
            order_id: 1,
            total_cents: 4999,
        })
        .await?;

    if let Some(order) = subscription.try_next().await? {
        println!("received order {}", order.order_id);
    }

    Ok(())
}
```

### Codecs

A `Codec` defines how a message is turned into bytes on publish and back into a
value on receipt. The default is `Json`, backed by `serde_json` and available
whenever the `json` feature is enabled, which it is by default.

To use a different wire format, implement `Codec` and pass it as the second type
parameter through `topic_with`. Both associated functions are generic over the
message type, so one codec type serves every message:

```rust
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use subway::prelude::*;

struct MessagePack;

impl Codec for MessagePack {
    fn encode<M: Serialize>(value: &M) -> Result<Bytes, Error> {
        rmp_serde::to_vec(value)
            .map(Bytes::from)
            .map_err(|e| Error::serialization(e.to_string()))
    }

    fn decode<M: DeserializeOwned>(bytes: &[u8]) -> Result<M, Error> {
        rmp_serde::from_slice(bytes).map_err(|e| Error::serialization(e.to_string()))
    }
}
```

The publisher and subscriber of a topic must agree on the codec. Bytes written
by one codec are only meaningful to the same codec on the other side.

### In-memory backend

`InMemoryTransport` broadcasts within a single process and needs no external
service. It is the default choice for tests and for applications that do not
span multiple processes:

```rust
use subway::{memory::InMemoryTransport, prelude::*};

let bus = Bus::new(InMemoryTransport::new());
```

Each topic is backed by a bounded broadcast channel. A subscriber that falls
further behind than the capacity skips the oldest messages and receives
`Error::Lagged`. The default capacity is 1024. Set a different one with
`InMemoryTransport::with_capacity`:

```rust
let bus = Bus::new(InMemoryTransport::with_capacity(4096));
```

### Redis backend

`RedisTransport` broadcasts across processes using Redis `PUBLISH` and
`SUBSCRIBE`, so publishers and subscribers can live in separate services or on
separate machines. It lives behind the `redis` feature:

```toml
[dependencies]
subway = { git = "https://github.com/wizrds/subway-rs", tag = "0.1.0", features = ["redis"] }
```

Build the transport from its builder, then wrap it in a `Bus` exactly as with
the in-memory backend. Every `topic`, `publish`, and `subscribe` call after this
point is identical:

```rust
use subway::{prelude::*, redis::RedisTransport};

let bus = Bus::new(
    RedisTransport::builder()
        .url("redis://127.0.0.1:6379")
        .build(|task| {
            tokio::spawn(task);
        })
        .await?,
);
```

The closure passed to `build` receives one background task and starts it on your
runtime. The task runs for as long as the transport exists, and unsubscribes
from Redis when a topic loses its last subscriber.

The transport uses one connection for all publishing and subscribing, and needs a
server that supports RESP3, such as Redis 6 or later. If the connection drops, it
reconnects and resubscribes by itself, and each subscription receives
`Error::Interrupted`.

| Setting | Default | Meaning |
|---|---|---|
| `url` | required | The Redis connection URL. |
| `capacity` | 1024 | Messages kept per topic for subscribers that fall behind. |
| `timeout` | 5 seconds | How long a publish or subscribe may take before it fails, including time spent reconnecting. |

## License

This project is licensed under the ISC License.

## Support & Feedback

If you encounter any issues or have feedback, please open an issue.

Made with ❤️ by Tim Pogue
