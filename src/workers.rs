use tokio::task::JoinHandle;

// Dropping a Tokio handle detaches its task. Keep child tasks tied to their owner.
#[derive(Default)]
pub struct Workers(Vec<JoinHandle<()>>);

impl Workers {
  pub fn add(&mut self, job: JoinHandle<()>) {
    self.0.retain(|handle| !handle.is_finished());
    self.0.push(job);
  }

  pub fn watch(&mut self, job: JoinHandle<()>) -> &mut JoinHandle<()> {
    self.add(job);
    self.0.last_mut().unwrap()
  }

  pub async fn stop(mut self) {
    for job in &self.0 {
      job.abort();
    }
    while let Some(job) = self.0.pop() {
      if !job.is_finished() {
        let _ = job.await;
      }
    }
  }
}

impl Drop for Workers {
  fn drop(&mut self) {
    for job in &self.0 {
      job.abort();
    }
  }
}
