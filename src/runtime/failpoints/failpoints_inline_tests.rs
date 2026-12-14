impl Registry {
#[cfg(test)]
        async fn eval(&self, name: &str) -> Option<Value> {
            self.point(name)?.eval(name).await
        }
}
