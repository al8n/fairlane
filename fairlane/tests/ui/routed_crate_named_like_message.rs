#[derive(fairlane::Routed)]
#[fairlane(crate = "Job::fairlane")]
enum Job {
  One(u8),
}

fn main() {}
