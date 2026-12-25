//! The service of `examples/sqs_publishing_deduplication.rs` written without the macros: the body
//! bounds its slot on `SqsPublishOptions`, which puts the `deduplication_id` step in reach.
//!
//! ```text
//! cargo test --example manual_sqs_publishing_deduplication --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! for queue in payments payments-uncharged; do
//!     docker compose -f docker-compose.test.yml exec localstack \
//!         awslocal sqs create-queue --queue-name "$queue"
//! done
//! docker compose -f docker-compose.test.yml exec localstack \
//!     awslocal sqs create-queue --queue-name charges.fifo --attributes FifoQueue=true
//! cargo run --example manual_sqs_publishing_deduplication --features testing,ruststream/logging -- run
//! ```

use std::future::{Future, ready};
use std::process::ExitCode;
use std::time::Duration;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::{self, JsonSchema};
use ruststream_sqs_sns::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "payments")]
struct Payment {
    id: u64,
    account: String,
    amount: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[outgoing(name = "charges.fifo")]
struct Charge {
    payment_id: u64,
    amount: u64,
}

#[derive(OutSlot)]
#[publishes(Charge)]
struct Charges;

// --8<-- [start:deduplication]
/// How long a payment waits before the next try. The mount site caps the tries: SQS refuses
/// some group ids, an empty one for example, however often they are sent.
const RETRY_AFTER: Duration = Duration::from_secs(60);

/// SQS delivers a message at least once, so this handler may run twice for one payment. Both
/// runs send the charge under the payment's id, and the FIFO queue keeps the first.
struct Bill;

impl<Entry> Handle<Payment, (), Outs<(Entry,)>> for Bill
where
    Entry: OutEntry<Charges, Wire: Publisher<Options = SqsPublishOptions>>,
{
    async fn handle(
        &self,
        payment: &Payment,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let charge = Charge {
            payment_id: payment.id,
            amount: payment.amount,
        };
        let sent = outs
            .get(Charges)
            .message(&charge)
            .group_id(&payment.account)
            .deduplication_id(format!("payment-{}", payment.id))
            .publish()
            .await;
        if let Err(err) = sent {
            tracing::warn!(payment.id, %err, "charge not sent");
            return Err(HandlerOutcome::retry_after(RETRY_AFTER));
        }
        Ok(())
    }
}
// --8<-- [end:deduplication]

struct Post;

impl Handle<Charge> for Post {
    fn handle(
        &self,
        charge: &Charge,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(charge.payment_id, charge.amount, "charge posted");
        ready(Ok(()))
    }
}

fn service(broker: SqsBroker) -> impl App {
    RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(broker, |b| {
        b.include(subscriber("payments", Bill).build())
            .out(Charges, Publish::default())
            // A payment that keeps failing leaves its queue after five deliveries.
            .max_attempts(nonzero!(5u32))
            .dead_letter("payments-uncharged")
            .build()
            .include(subscriber("charges.fifo", Post).build())
    })
}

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
    use ruststream_sqs_sns::prelude::*;

    use super::{Charge, Charges, Payment, RETRY_AFTER, broker, service};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_payment_delivered_twice_is_charged_once() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker("http://localhost:4566"))).await?;
        let payment = Payment {
            id: 7,
            account: "acme".to_owned(),
            amount: 120,
        };
        for _ in 0..2 {
            tb.broker::<SqsBroker>().message(&payment).publish().await?;
        }

        tb.broker::<SqsBroker>()
            .subscriber("payments")
            .assert_called(2);
        tb.out::<Charges>().assert_called(2).with_options(
            &SqsPublishOptions::default()
                .group_id("acme")
                .deduplication_id("payment-7"),
        );
        tb.broker::<SqsBroker>()
            .subscriber("charges.fifo")
            .assert_called_once()
            .with(&Charge {
                payment_id: 7,
                amount: 120,
            });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_payments_are_two_charges() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker("http://localhost:4566"))).await?;
        for id in [7, 8] {
            tb.broker::<SqsBroker>()
                .message(&Payment {
                    id,
                    account: "acme".to_owned(),
                    amount: 120,
                })
                .publish()
                .await?;
        }

        tb.broker::<SqsBroker>()
            .subscriber("charges.fifo")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_group_id_sqs_refuses_stops_after_five_deliveries() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker("http://localhost:4566"))).await?;
        // A group id takes no spaces, so SQS refuses every try.
        tb.broker::<SqsBroker>()
            .message(&Payment {
                id: 9,
                account: "Jane Doe".to_owned(),
                amount: 120,
            })
            .publish()
            .await?;
        // One wait more than five deliveries need: a sixth would show.
        for _ in 0..5 {
            tb.advance(RETRY_AFTER).await?;
        }

        tb.broker::<SqsBroker>()
            .subscriber("payments")
            .assert_called(5)
            .settled(HandlerOutcome::retry_after(RETRY_AFTER));
        tb.broker::<SqsBroker>()
            .published::<Charge>("charges.fifo")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }
}
