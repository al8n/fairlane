#[derive(fairlane::Routed)]
#[fairlane(lane = "jobs::Prio")]
enum Job {
  One(u8),
}

fn main() {}
