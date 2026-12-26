//! [`SqsPublisher`] (direct-to-queue) with its policy, and the per-message settings and builder
//! steps both of this crate's publishers share.

// Without the `testing` feature the transport has one variant, so a `match` on it has a single
// arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt::Write as _;
use std::future::{Future, ready};
use std::hash::{BuildHasher, RandomState};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use aws_sdk_sqs::Client as SqsClient;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::{Binding, Bindings};
use ruststream::runtime::{PublishBuilder, PublishSink};
use ruststream::{
    HeaderMap, OutgoingFor, OutgoingMessage, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher, Take,
};
#[cfg(feature = "asyncapi")]
use serde::Serialize;

use crate::broker::{ConnectedSqsBroker, Core, CoreCell, Transport};
use crate::error::{SqsError, sdk_err};
#[cfg(feature = "testing")]
use crate::in_process;
use crate::message::{Body, encode_attributes, encode_body};
#[cfg(feature = "asyncapi")]
use crate::queue::SQS_BINDING_VERSION;

/// The settings one publish may differ from the next in, on both SQS and SNS.
///
/// Both fields are FIFO settings: they reach the wire on a `.fifo` queue or topic and have no
/// meaning anywhere else, so naming one for a standard destination is a publish error rather
/// than a value quietly dropped. Every field is optional - what a call leaves alone keeps what
/// the mount site's [`SqsPublish`] fixed.
///
/// A call site fills it through the steps of [`SqsPublishSteps`], never by hand; the
/// constructors below are for a test that asserts on what a publish carried
/// (`tb.out::<Marker>().with_options(..)`).
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "testing")]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_sqs_sns::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// struct Order {
///     id: u64,
///     customer: String,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Order)]
/// struct Shipments;
///
/// #[subscriber(SqsQueue::new("orders"))]
/// async fn ship(
///     order: &Order,
///     Out(shipments): Out<impl Publisher<Options = SqsPublishOptions>, Shipments>,
/// ) -> HandlerOutcome {
///     if shipments
///         .message(order)
///         .to("shipments.fifo")
///         .group_id(&order.customer)
///         .publish()
///         .await
///         .is_err()
///     {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("shipping", "0.1.0")).with_broker(SqsBroker::new(), |b| {
///         // SQS refuses some group ids however often they are sent, so the tries are capped.
///         b.include(ship)
///             .out(Shipments, Publish::default())
///             .max_attempts(nonzero!(5u32))
///             .dead_letter("orders-unshipped")
///             .build()
///     })
/// }
///
/// pub async fn an_order_ships_in_its_customers_group() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     let order = Order { id: 1, customer: "user-42".into() };
///     tb.broker::<SqsBroker>().message(&order).to("orders").publish().await?;
///     tb.out::<Shipments>()
///         .assert_called_once()
///         .with_options(&SqsPublishOptions::default().group_id("user-42"));
///     Ok(())
/// }
/// # }
/// # #[cfg(feature = "testing")]
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     tokio::runtime::Runtime::new()?.block_on(demo::an_order_ships_in_its_customers_group())
/// # }
/// # #[cfg(not(feature = "testing"))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub struct SqsPublishOptions {
    /// The FIFO message group id this message is ordered within.
    pub group_id: Option<String>,
    /// The FIFO deduplication id, the idempotency key of this send. Unset means the crate
    /// supplies one no other send carries, a replica's or a restarted process's included, so two
    /// identical payloads never collapse into one.
    pub deduplication_id: Option<String>,
}

impl SqsPublishOptions {
    /// Orders this message within `group`.
    pub fn group_id(mut self, group: impl Into<String>) -> Self {
        self.group_id = Some(group.into());
        self
    }

    /// Deduplicates this message under `id` within the queue's five-minute window.
    pub fn deduplication_id(mut self, id: impl Into<String>) -> Self {
        self.deduplication_id = Some(id.into());
        self
    }
}

/// The per-message settings of this crate's publishers, on the publish builder.
///
/// The steps are the call site's half of [`SqsPublishOptions`]: they win over the group the
/// mount site's [`SqsPublish`] fixed, for that one message. The bound is on the sink's options
/// type, so they appear on a builder over an SQS or SNS publisher and on no other broker's.
///
/// The trait is in the [prelude](crate::prelude); a handler body that names a step is the one
/// place a body imports this crate's prelude instead of the framework's, and bounds its slot
/// `Out<impl Publisher<Options = SqsPublishOptions>, Marker>`.
///
/// # Examples
///
/// ```
/// use ruststream_sqs_sns::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Outgoing, Serialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Order)]
/// struct Shipments;
///
/// #[subscriber("orders")]
/// async fn ship(
///     order: &Order,
///     Out(shipments): Out<impl Publisher<Options = SqsPublishOptions>, Shipments>,
/// ) -> HandlerOutcome {
///     // This one order ships in its customer's group, over the mount site's default group.
///     if shipments
///         .message(order)
///         .to("shipments.fifo")
///         .group_id(format!("customer-{}", order.id))
///         .publish()
///         .await
///         .is_err()
///     {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[app]
/// fn service() -> impl App {
///     RustStream::new(AppInfo::new("shipping", "0.1.0")).with_broker(SqsBroker::new(), |b| {
///         b.include(ship)
///             .out(Shipments, Publish::default().group_id("orders"))
///             .build()
///     })
/// }
/// ```
pub trait SqsPublishSteps: Sized {
    /// Orders this one message within `group` (a `.fifo` destination only).
    #[must_use]
    fn group_id(self, group: impl Into<String>) -> Self;

    /// Deduplicates this one message under `id` (a `.fifo` destination only).
    #[must_use]
    fn deduplication_id(self, id: impl Into<String>) -> Self;
}

impl<Sink, Body, Enc, Hdrs, Dest> SqsPublishSteps for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
where
    Sink: PublishSink<Options = SqsPublishOptions>,
{
    fn group_id(mut self, group: impl Into<String>) -> Self {
        self.options_mut()
            .get_or_insert_with(SqsPublishOptions::default)
            .group_id = Some(group.into());
        self
    }

    fn deduplication_id(mut self, id: impl Into<String>) -> Self {
        self.options_mut()
            .get_or_insert_with(SqsPublishOptions::default)
            .deduplication_id = Some(id.into());
        self
    }
}

/// Publishes messages directly to SQS queues (name or URL as the destination).
///
/// On a FIFO queue (a `.fifo` destination) every send carries a message group id and a
/// deduplication id: [`SqsPublishSteps`] names them per call, the mount site's [`SqsPublish`]
/// fixes the group for the whole position, and a message carrying the `partition-key` header
/// names its own group the portable way. Buildable before `connect` and usable until
/// `shutdown`; afterwards every publish reports [`SqsError::NotConnected`] instead of silently
/// succeeding.
#[derive(Clone)]
pub struct SqsPublisher {
    cell: CoreCell,
    default_group: Option<String>,
    /// Whether a policy paired this publisher, which is when the test harness records what it
    /// publishes and asks the broker where each publish went: to this queue, or to a topic of
    /// the same name.
    #[cfg(all(feature = "testing", feature = "sns"))]
    paired: bool,
}

impl std::fmt::Debug for SqsPublisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqsPublisher").finish_non_exhaustive()
    }
}

impl SqsPublisher {
    pub(crate) fn new(cell: CoreCell) -> Self {
        Self {
            cell,
            default_group: None,
            #[cfg(all(feature = "testing", feature = "sns"))]
            paired: false,
        }
    }

    /// The publisher the policy paired: the same connection, under the group the policy fixed.
    pub(crate) fn paired_by_policy(mut self, group: Option<String>) -> Self {
        self.default_group = group;
        #[cfg(all(feature = "testing", feature = "sns"))]
        {
            self.paired = true;
        }
        self
    }

    /// Notes where a publish this paired publisher made went, for the test harness.
    #[cfg(all(feature = "testing", feature = "sns"))]
    fn note(&self, destination: &str) {
        if self.paired
            && let Some(core) = self.cell.get()
        {
            core.routing
                .published(destination, in_process::Surface::Queue);
        }
    }

    fn core(&self) -> Result<&Core, SqsError> {
        let core = self.cell.get().ok_or(SqsError::NotConnected)?;
        core.ensure_open()?;
        Ok(core)
    }
}

/// Whether a destination names a FIFO resource. Kept case-insensitive to satisfy the
/// extension-comparison lint; AWS itself only accepts the lowercase suffix.
pub(crate) fn is_fifo(name: &str) -> bool {
    name.to_ascii_lowercase().ends_with(".fifo")
}

/// Where generated deduplication ids come from: 64 random bits drawn once, then a counter.
///
/// Nothing a process knows about itself tells it apart from a replica or from its own restart
/// (containers run as PID 1), so the bits come from std's hasher keys, which the OS seeds.
struct DedupIds {
    nonce: u64,
    sequence: AtomicU64,
}

impl DedupIds {
    /// The longest id: `rs-`, 16 hex digits, a dash and the 20 digits of `u64::MAX`.
    const MAX_LEN: usize = 40;

    fn new() -> Self {
        Self {
            nonce: RandomState::new().hash_one(0_u8),
            sequence: AtomicU64::new(0),
        }
    }

    fn next(&self) -> String {
        // Reserved whole, because `format!` would grow the string twice on every publish.
        let mut id = String::with_capacity(Self::MAX_LEN);
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        write!(id, "rs-{:016x}-{sequence}", self.nonce).expect("a String takes every write");
        id
    }
}

/// A deduplication id no other send carries, from this process or another: FIFO queues without
/// content-based deduplication require one per message, and an explicit id also wins over
/// content-based deduplication, so two legitimate identical payloads never collapse.
fn dedup_id() -> String {
    static IDS: LazyLock<DedupIds> = LazyLock::new(DedupIds::new);
    IDS.next()
}

/// The FIFO fields one send carries.
#[derive(Debug, Clone)]
pub(crate) struct FifoSettings {
    pub(crate) group: String,
    pub(crate) deduplication: String,
}

/// Resolves the FIFO settings of one publish, or refuses a destination that cannot honour them.
///
/// The ladder is specific to general: the call's own step, then the `partition-key` header the
/// message carries (the spelling that travels across brokers), then the group the mount site
/// fixed, then `"default"`, because FIFO rejects a send with no group at all.
///
/// Only this crate's own settings refuse a standard destination. A `partition-key` header is a
/// portable hint a service may set for every broker it publishes to, so it names no group on a
/// standard queue; it travels there as an ordinary attribute and comes back as the same header.
pub(crate) fn fifo_settings(
    destination: &str,
    fifo: bool,
    options: Option<&SqsPublishOptions>,
    partition_key: Option<String>,
    default_group: Option<&str>,
) -> Result<Option<FifoSettings>, SqsError> {
    let named_group = options
        .and_then(|options| options.group_id.clone())
        .or_else(|| default_group.map(ToOwned::to_owned));
    let named_deduplication = options.and_then(|options| options.deduplication_id.clone());
    if !fifo {
        if let Some(setting) = named_group
            .is_some()
            .then_some("a message group id")
            .or_else(|| {
                named_deduplication
                    .is_some()
                    .then_some("a deduplication id")
            })
        {
            return Err(SqsError::NotFifo {
                destination: destination.to_owned(),
                setting,
            });
        }
        return Ok(None);
    }
    Ok(Some(FifoSettings {
        group: options
            .and_then(|options| options.group_id.clone())
            .or(partition_key)
            .or_else(|| default_group.map(ToOwned::to_owned))
            .unwrap_or_else(|| "default".to_owned()),
        deduplication: named_deduplication.unwrap_or_else(dedup_id),
    }))
}

impl Publisher for SqsPublisher {
    /// The SQS body is a `String` the client keeps for the request, and the crate builds it out of
    /// the payload, so the publisher takes the buffer the framework wrote.
    type Payload = Take;
    type Error = SqsError;
    type Options = SqsPublishOptions;

    /// A publish refused before the request is built (a closed connection, a queue that does not
    /// resolve, a header or a FIFO setting SQS refuses) hands the message back whole. One the
    /// service refuses comes back without it: the client consumed the body.
    async fn publish<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&Self::Options>,
    ) -> PublishOutcome<'msg, SqsError, Take> {
        #[cfg(all(feature = "testing", feature = "sns"))]
        let destination = msg.name();
        let sent = self.send(msg, options).await;
        #[cfg(all(feature = "testing", feature = "sns"))]
        if sent.is_ok() {
            self.note(destination);
        }
        sent
    }
}

impl SqsPublisher {
    /// `SendMessage` of one message to the queue it names.
    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&SqsPublishOptions>,
    ) -> PublishOutcome<'msg, SqsError, Take> {
        let core = match self.core() {
            Ok(core) => core,
            Err(err) => return Err(PublishMessageError::with_message(err, msg)),
        };
        let aws = match &core.transport {
            Transport::Aws(aws) => aws,
            #[cfg(feature = "testing")]
            Transport::InProcess(bus) => {
                return in_process::send(bus, msg, options, self.default_group.as_deref());
            }
        };
        let url = match aws.queue_url(msg.name()).await {
            Ok(url) => url,
            Err(err) => return Err(PublishMessageError::with_message(err, msg)),
        };
        // The destination is the caller's string and outlives the message the body is taken from.
        let (destination, payload, headers) = msg.into_parts();
        let body = encode_body(payload);
        let fifo = is_fifo(destination) || is_fifo(&url);
        let prepared = encode_attributes(&headers, body.base64_marker(), fifo, destination)
            .and_then(|(attributes, partition_key)| {
                let settings = fifo_settings(
                    destination,
                    fifo,
                    options,
                    partition_key,
                    self.default_group.as_deref(),
                )?;
                Ok((attributes, settings))
            });
        let (attributes, settings) = match prepared {
            Ok(prepared) => prepared,
            Err(err) => return Err(unsent(err, destination, body, headers)),
        };

        let mut send = aws
            .clients
            .sqs(SqsClient::send_message)
            .queue_url(&url)
            .message_body(body.into_string());
        if !attributes.is_empty() {
            send = send.set_message_attributes(Some(attributes));
        }
        if let Some(settings) = settings {
            send = send
                .message_group_id(settings.group)
                .message_deduplication_id(settings.deduplication);
        }
        send.send().await.map(|_| ()).map_err(|e| {
            PublishMessageError::new(SqsError::Publish {
                destination: destination.to_owned(),
                source: sdk_err(&e),
            })
        })
    }
}

/// The refusal of a publish whose body was already taken, carrying the message rebuilt from its
/// parts: the destination, the payload as it was written and the headers.
pub(crate) fn unsent(
    error: SqsError,
    destination: &str,
    body: Body,
    headers: HeaderMap,
) -> PublishMessageError<SqsError, OutgoingFor<'_, Take>> {
    PublishMessageError::with_message(
        error,
        OutgoingMessage::assembled(destination, body.into_payload(), headers),
    )
}

/// The `sqs` channel binding a publish position writes: the queue the messages leave for.
///
/// The publish half of the binding [`SqsQueue`](crate::SqsQueue) writes, and narrower on
/// purpose. A position knows the destination's name and whether it is FIFO; the polling and the
/// visibility timeout belong to the subscription that reads the queue, and stay on its half.
#[cfg(feature = "asyncapi")]
#[derive(Serialize)]
struct SqsPublishChannel<'a> {
    queue: PublishedQueue<'a>,
}

/// The specification's Queue object with the two fields it requires, and nothing a policy would
/// have to invent.
#[cfg(feature = "asyncapi")]
#[derive(Serialize)]
struct PublishedQueue<'a> {
    name: &'a str,
    #[serde(rename = "fifoQueue")]
    fifo_queue: bool,
}

/// What a publish to `channel` adds to that channel in the generated `AsyncAPI` document.
///
/// A policy declares this broker's settings and never a destination, so the queue's name is the
/// one the mount site resolved and handed here - a reply's clause, a slot's entry, a
/// dead-letter declaration. Whether that queue is FIFO is read off the same name, because the
/// `.fifo` suffix is what makes a queue FIFO on SQS.
#[cfg(feature = "asyncapi")]
fn sqs_channel_binding(channel: &str) -> Bindings {
    let body = SqsPublishChannel {
        queue: PublishedQueue {
            name: channel,
            fifo_queue: is_fifo(channel),
        },
    };
    // A binding that fails to build is a binding the document goes without: a broker never
    // holds up a service over a description of itself.
    Binding::new("sqs", SQS_BINDING_VERSION, &body)
        .map(|binding| Bindings::new().with(binding))
        .unwrap_or_default()
}

/// The publish policy for [`SqsPublisher`]: pure declaration, constructible anywhere, paired
/// with the connected broker by the runtime after `connect`.
///
/// It is also the broker's [`DefaultPublish`](ruststream::DefaultPublish) policy, so a replying
/// handler whose mount binds no reply position of its own replies through it, and
/// `.out_reply(SqsPublish)` only ever restates the default. `SnsPublish` (the `sns` feature) is
/// the step that changes the answer.
///
/// The group is the one FIFO setting a policy fixes, because it belongs to a position: every
/// message a slot publishes is ordered within the same group. A deduplication id is the
/// idempotency key of one message, and a constant one would collapse a position's whole output
/// into a single delivery, so it is named per call or left to the crate.
///
/// # Examples
///
/// ```
/// use ruststream_sqs_sns::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Order)]
/// struct Shipments;
///
/// #[subscriber(SqsQueue::new("orders"))]
/// async fn ship(order: &Order, Out(shipments): Out<impl Publisher, Shipments>) -> HandlerOutcome {
///     match shipments.message(order).to("shipments.fifo").publish().await {
///         Ok(()) => HandlerOutcome::ack(),
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// #[app]
/// fn service() -> impl App {
///     RustStream::new(AppInfo::new("shipping", "0.1.0")).with_broker(SqsBroker::new(), |b| {
///         // Everything this position publishes is ordered within one group.
///         b.include(ship)
///             .out(Shipments, SqsPublish::default().group_id("orders"))
///             .build()
///     })
/// }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[must_use]
pub struct SqsPublish {
    group_id: Option<String>,
}

impl SqsPublish {
    /// Orders everything this position publishes within `group`, unless a call names another.
    pub fn group_id(mut self, group: impl Into<String>) -> Self {
        self.group_id = Some(group.into());
        self
    }
}

impl PublishPolicy<ConnectedSqsBroker> for SqsPublish {
    type Live = SqsPublisher;

    fn pair(
        self,
        connected: &ConnectedSqsBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.publisher().paired_by_policy(self.group_id)))
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        sqs_channel_binding(channel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The FIFO fields one publish would send, or the refusal it would report.
    fn settings(
        destination: &str,
        options: Option<&SqsPublishOptions>,
        partition_key: Option<&str>,
        default_group: Option<&str>,
    ) -> Result<Option<FifoSettings>, SqsError> {
        fifo_settings(
            destination,
            is_fifo(destination),
            options,
            partition_key.map(ToOwned::to_owned),
            default_group,
        )
    }

    #[test]
    fn a_call_step_wins_over_the_message_key_and_the_mount_site() {
        let options = SqsPublishOptions::default().group_id("call");
        let resolved = settings("orders.fifo", Some(&options), Some("header"), Some("mount"))
            .expect("a fifo destination takes every group")
            .expect("a fifo destination carries a group");
        assert_eq!(resolved.group, "call");
    }

    #[test]
    fn the_message_key_wins_over_the_mount_site() {
        let resolved = settings("orders.fifo", None, Some("header"), Some("mount"))
            .expect("a fifo destination takes every group")
            .expect("a fifo destination carries a group");
        assert_eq!(resolved.group, "header");
    }

    #[test]
    fn the_mount_site_group_holds_when_nothing_else_names_one() {
        let resolved = settings("orders.fifo", None, None, Some("mount"))
            .expect("a fifo destination takes every group")
            .expect("a fifo destination carries a group");
        assert_eq!(resolved.group, "mount");
    }

    #[test]
    fn a_fifo_send_that_names_no_group_still_carries_one() {
        let resolved = settings("orders.fifo", None, None, None)
            .expect("a fifo destination takes every group")
            .expect("a fifo destination carries a group");
        assert_eq!(resolved.group, "default");
        assert!(resolved.deduplication.starts_with("rs-"));
    }

    #[test]
    fn an_explicit_deduplication_id_replaces_the_generated_one() {
        let options = SqsPublishOptions::default().deduplication_id("order-42");
        let resolved = settings("orders.fifo", Some(&options), None, None)
            .expect("a fifo destination takes every setting")
            .expect("a fifo destination carries a group");
        assert_eq!(resolved.deduplication, "order-42");
    }

    #[test]
    fn two_processes_never_send_the_same_id() {
        // Replicas and restarts share a PID and count their sends from zero alike.
        let first = DedupIds::new();
        let second = DedupIds::new();
        assert_ne!(first.next(), second.next());
    }

    #[test]
    fn a_generated_id_is_allocated_once() {
        let reserved = String::with_capacity(DedupIds::MAX_LEN).capacity();
        for sequence in [0, u64::MAX] {
            let ids = DedupIds {
                nonce: u64::MAX,
                sequence: AtomicU64::new(sequence),
            };
            assert_eq!(ids.next().capacity(), reserved, "the id outgrew its buffer");
        }
    }

    #[test]
    fn a_standard_queue_refuses_a_setting_it_cannot_honour() {
        let options = SqsPublishOptions::default().group_id("call");
        let refused = settings("orders", Some(&options), None, None)
            .expect_err("a standard queue cannot order a group");
        assert!(matches!(refused, SqsError::NotFifo { .. }));

        let refused = settings("orders", None, None, Some("mount"))
            .expect_err("a mount-site group is just as unhonourable there");
        assert!(matches!(refused, SqsError::NotFifo { .. }));
    }

    #[test]
    fn a_portable_partition_key_names_no_group_on_a_standard_queue() {
        let resolved =
            settings("orders", None, Some("header"), None).expect("a portable hint is not an ask");
        assert!(resolved.is_none());
    }
}
