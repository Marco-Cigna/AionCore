//! Leave headroom in the 1024-entry session rings while a turn relay drains.
//! Check only at batch boundaries. A slow optional subscriber must never
//! block a reader indefinitely, in particular while it owns a control reply.
use tokio::sync::broadcast;

#[derive(Default)]
pub(super) struct EventPressure(u8);

impl EventPressure {
    pub(super) async fn before_batch(&mut self, tx: &super::delivery::EventSender, batch: u8) {
        if !tx.has_owner() {
            return self.observer_batch(tx.observers(), batch).await;
        }
        // The persistence queue is independent. Yield cooperatively for hot
        // pipes, never sleep for a stalled observer on a control reader.
        self.0 = self.0.saturating_add(batch);
        if self.0 >= 32 {
            self.0 = 0;
            tokio::task::yield_now().await;
        }
    }

    async fn observer_batch<T>(&mut self, tx: &broadcast::Sender<T>, batch: u8) {
        self.0 = self.0.saturating_add(batch);
        if self.0 < 32 {
            return;
        }
        self.0 = 0;
        if tx.len() < 768 {
            return;
        }
        // len() reflects the slowest observer. Do not penalize an active
        // turn for an optional listener when there is more than one reader.
        tokio::task::yield_now().await;
        if tx.receiver_count() != 1 {
            return;
        }
        for _ in 0..8 {
            if tx.len() < 768 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        // If a reader stays stalled, check again at the next batch
        // boundary. A bounded wait per *frame* would starve control replies.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ordered_when_a_burst_exceeds_the_ring_and_consumer_resumes() {
        let (tx, mut rx) = broadcast::channel(1024);
        let producer = tokio::spawn(async move {
            let mut pressure = EventPressure::default();
            for n in 0..4096 {
                pressure.observer_batch(&tx, 1).await;
                tx.send(n).unwrap();
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        for n in 0..4096 {
            assert_eq!(rx.recv().await.unwrap(), n);
        }
        producer.await.unwrap();
    }

    #[tokio::test]
    async fn stalled_optional_observer_does_not_pin_reader() {
        let (tx, _rx) = broadcast::channel(1024);
        for n in 0..800 {
            tx.send(n).unwrap();
        }
        let _second = tx.subscribe();
        let mut pressure = EventPressure::default();
        // 128 checks would exhaust this timeout if each slept for 8 ms.
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            for _ in 0..128 {
                pressure.observer_batch(&tx, 32).await;
            }
        })
        .await
        .unwrap();
    }
}
