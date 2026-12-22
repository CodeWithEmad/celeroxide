//! Asking the workers about their queues, and RabbitMQ about the length of those.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_lite::StreamExt;
use lapin::options::{ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{Channel, Connection, Consumer, ExchangeKind};
use tokio::time::timeout;

use super::{BROKER_TIMEOUT, broadcast, consume};
use crate::broker::messages::Inquiry;
use crate::broker::{REPLY_PIDBOX, REPLY_TIMEOUT, Result, unique_id};
use crate::metrics::Queue;

const NOT_FOUND: u16 = 404;

pub struct Scraper {
    connection: Connection,
    channel: Channel,
    reply_id: String,
    replies: Consumer,
    /// Workers that answered the last scrape. `None` before the first one.
    answered: Option<BTreeSet<String>>,
}

impl Scraper {
    pub async fn new(connection: Connection) -> Result<Self> {
        let channel = connection.create_channel().await?;
        let reply_id = unique_id();
        let queue = format!("{reply_id}.{REPLY_PIDBOX}");
        channel
            .exchange_declare(
                REPLY_PIDBOX.into(),
                ExchangeKind::Direct,
                ExchangeDeclareOptions::default(),
                FieldTable::default(),
            )
            .await?;
        channel
            .queue_declare(
                queue.as_str().into(),
                QueueDeclareOptions::exclusive().auto_delete(),
                FieldTable::default(),
            )
            .await?;
        channel
            .queue_bind(
                queue.as_str().into(),
                REPLY_PIDBOX.into(),
                reply_id.as_str().into(),
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await?;
        let replies = consume(&channel, &queue).await?;
        Ok(Self {
            connection,
            channel,
            reply_id,
            replies,
            answered: None,
        })
    }

    pub async fn inspect(
        &mut self,
        known: &BTreeSet<String>,
        nodes: BTreeSet<String>,
    ) -> Result<BTreeMap<String, Queue>> {
        let inquiry = self.ask_workers(nodes).await?;
        let mut queues = inquiry.tally(known);
        timeout(BROKER_TIMEOUT, self.measure(&mut queues)).await??;
        Ok(queues)
    }

    async fn ask_workers(&mut self, mut nodes: BTreeSet<String>) -> Result<Inquiry> {
        let mut inquiry = Inquiry::new();
        for (method, ticket) in inquiry.questions() {
            let reply = Some((self.reply_id.as_str(), ticket));
            timeout(BROKER_TIMEOUT, broadcast(&self.channel, method, reply)).await??;
        }
        // RabbitMQ doesn't say how many workers got the question. Stop once everyone we
        // know of has answered: those with a recent heartbeat, and those that answered
        // last time. The first scrape knows too little, so it sits out the timeout.
        let complete = self.answered.take().map(|mut answered| {
            nodes.append(&mut answered);
            nodes
        });
        while !complete
            .as_ref()
            .is_some_and(|nodes| !nodes.is_empty() && inquiry.has_answers_from(nodes))
        {
            let wait = Duration::from_secs(REPLY_TIMEOUT);
            let Ok(reply) = timeout(wait, self.replies.next()).await else {
                break;
            };
            let reply = reply.ok_or("the broker ended the reply subscription")??;
            let ticket = reply
                .properties
                .headers()
                .as_ref()
                .and_then(|h| h.inner().get("ticket"))
                .and_then(|value| match value {
                    AMQPValue::LongString(s) => std::str::from_utf8(s.as_bytes()).ok(),
                    AMQPValue::ShortString(s) => Some(s.as_str()),
                    _ => None,
                });
            inquiry.answer(ticket, &reply.data)?;
        }
        self.answered = Some(inquiry.queues.keys().cloned().collect());
        Ok(inquiry)
    }

    async fn measure(&self, queues: &mut BTreeMap<String, Queue>) -> Result<()> {
        // Asking for a queue that doesn't exist closes the channel, so use a spare one.
        let mut channel = self.connection.create_channel().await?;
        for (name, queue) in queues {
            let options = QueueDeclareOptions::default().passive();
            let declared = channel
                .queue_declare(name.as_str().into(), options, FieldTable::default())
                .await;
            queue.consumers = Some(0);
            match declared {
                Ok(found) => {
                    queue.length = found.message_count().into();
                    queue.consumers = Some(found.consumer_count().into());
                }
                Err(e) if is_not_found(&e) => {
                    crate::debug!("Queue '{name}' not found");
                    channel = self.connection.create_channel().await?;
                }
                Err(e) => return Err(e.into()),
            }
        }
        let _ = channel.close(200, "bye".into()).await;
        Ok(())
    }
}

fn is_not_found(error: &lapin::Error) -> bool {
    matches!(error.kind(), lapin::ErrorKind::ProtocolError(e) if e.get_id() == NOT_FOUND)
}
