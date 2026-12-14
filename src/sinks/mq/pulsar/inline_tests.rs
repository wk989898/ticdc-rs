impl Spec {
#[cfg(test)]
    async fn publish(
        &self,
        producer: &mut Producer<TokioExecutor>,
        message: ::pulsar::producer::Message,
    ) -> Result<()> {
        let receipt = self.enqueue(producer, message).await?;
        self.confirm(receipt).await
    }
}
