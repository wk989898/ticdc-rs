impl Messages {
#[cfg(test)]
    pub(super) fn normalized(&self) -> serde_json::Value {
        let mut value = serde_json::to_value(self).unwrap();
        let retry = self.client_retry_rate_limit;
        if !retry.is_finite() {
            value["client-retry-rate-limit"] = if retry.is_nan() {
                "NaN"
            } else if retry > 0.0 {
                "+Inf"
            } else {
                "-Inf"
            }
            .into();
        }
        value
    }
}
