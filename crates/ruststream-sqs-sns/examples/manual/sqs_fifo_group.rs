//! The service of `examples/sqs_fifo_group.rs` written without the macros: the body bounds its
//! slot on `SqsPublishOptions` to name a group per message, and the startup hook's policy fixes
//! the group of everything the hook sends.
//!
//! ```text
//! cargo test --example manual_sqs_fifo_group --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! for queue in orders orders-unplaced; do
//!     docker compose -f docker-compose.test.yml exec localstack \
//!         awslocal sqs create-queue --queue-name "$queue"
//! done
//! docker compose -f docker-compose.test.yml exec localstack \
//!     awslocal sqs create-queue --queue-name fulfillment.fifo --attributes FifoQueue=true
//! cargo run --example manual_sqs_fifo_group --features testing,ruststream/logging -- run
//! ```

use std::future::{Future, ready};
use std::io;
use std::process::ExitCode;
use std::time::Duration;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::{self, JsonSchema};
use ruststream_sqs_sns::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
    customer: String,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "fulfillment.fifo")]
struct OrderPlaced {
    id: u64,
    customer: String,
}

#[derive(OutSlot)]
#[publishes(OrderPlaced)]
struct Placements;

// --8<-- [start:publish]
/// How long an order waits before the next try. The mount site caps the tries: SQS refuses
/// some group ids, an empty one for example, however often they are sent.
const RETRY_AFTER: Duration = Duration::from_secs(60);

/// One customer's orders reach fulfillment in the order they were placed; different customers'
/// orders do not wait for each other. The group is the customer.
struct Place;

impl<Entry> Handle<Order, (), Outs<(Entry,)>> for Place
where
    Entry: OutEntry<Placements, Wire: Publisher<Options = SqsPublishOptions>>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let placed = OrderPlaced {
            id: order.id,
            customer: order.customer.clone(),
        };
        let sent = outs
            .get(Placements)
            .message(&placed)
            .group_id(&order.customer)
            .publish()
            .await;
        if let Err(err) = sent {
            tracing::warn!(order.id, %err, "order not placed");
            return Err(HandlerOutcome::retry_after(RETRY_AFTER));
        }
        Ok(())
    }
}
// --8<-- [end:publish]

struct Fulfil;

impl Handle<OrderPlaced> for Fulfil {
    fn handle(
        &self,
        order: &OrderPlaced,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(order.id, order.customer, "order fulfilled");
        ready(Ok(()))
    }
}

/// The orders a previous run accepted and did not hand on; a real service reads its own store.
fn pending() -> Vec<OrderPlaced> {
    vec![OrderPlaced {
        id: 1,
        customer: "acme".to_owned(),
    }]
}

// --8<-- [start:policy]
fn service(broker: SqsBroker) -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
        b
            // The replay keeps its own order: every message the hook sends is in the group `replay`.
            .after_startup(
                Publish::default().group_id("replay"),
                async move |sqs| -> io::Result<()> {
                    for order in pending() {
                        sqs.message(&order)
                            .publish()
                            .await
                            .map_err(io::Error::other)?;
                    }
                    Ok(())
                },
            )
            .include(subscriber("orders", Place).build())
            .out(Placements, Publish::default())
            // An order that keeps failing leaves its queue after five deliveries.
            .max_attempts(nonzero!(5u32))
            .dead_letter("orders-unplaced")
            .build()
            .include(subscriber("fulfillment.fifo", Fulfil).build())
    })
}
// --8<-- [end:policy]

/// The broker for a local stack; production builds `SqsBroker::new()` and lets the SDK resolve
/// the region and credentials.
fn broker(endpoint: &str) -> SqsBroker {
    SqsBroker::new()
        .endpoint(endpoint)
        .test_credentials()
        .region("us-east-1")
}

fn app() -> impl App {
    service(broker("http://localhost:4566"))
}

// What `#[ruststream::app]` writes: the command line on a multi-threaded Tokio runtime.
fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_sqs_sns::PARTITION_KEY_HEADER;
    use ruststream_sqs_sns::prelude::*;

    use super::{Order, OrderPlaced, Placements, RETRY_AFTER, broker, service};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_replay_rides_the_group_the_policy_fixed() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker("http://localhost:4566"))).await?;
        tb.settle().await?;

        // A FIFO delivery carries its message group in the partition-key header.
        tb.broker::<SqsBroker>()
            .published::<OrderPlaced>("fulfillment.fifo")
            .assert_called_once()
            .with_header(PARTITION_KEY_HEADER, "replay");
        tb.broker::<SqsBroker>()
            .subscriber("fulfillment.fifo")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_order_rides_its_customers_group() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker("http://localhost:4566"))).await?;
        tb.settle().await?;
        tb.broker::<SqsBroker>()
            .message(&Order {
                id: 2,
                customer: "globex".to_owned(),
            })
            .publish()
            .await?;

        tb.out::<Placements>()
            .assert_called_once()
            .with_options(&SqsPublishOptions::default().group_id("globex"));
        tb.broker::<SqsBroker>()
            .published::<OrderPlaced>("fulfillment.fifo")
            .assert_called(2)
            .with(&OrderPlaced {
                id: 2,
                customer: "globex".to_owned(),
            })
            .with_header(PARTITION_KEY_HEADER, "globex");
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_group_id_sqs_refuses_stops_after_five_deliveries() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker("http://localhost:4566"))).await?;
        // A group id takes no spaces, so SQS refuses every try.
        tb.broker::<SqsBroker>()
            .message(&Order {
                id: 9,
                customer: "Jane Doe".to_owned(),
            })
            .publish()
            .await?;
        // One wait more than five deliveries need: a sixth would show.
        for _ in 0..5 {
            tb.advance(RETRY_AFTER).await?;
        }

        tb.broker::<SqsBroker>()
            .subscriber("orders")
            .assert_called(5)
            .settled(HandlerOutcome::retry_after(RETRY_AFTER));
        // The one placement is the startup replay.
        tb.broker::<SqsBroker>()
            .published::<OrderPlaced>("fulfillment.fifo")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    }
}
