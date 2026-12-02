#[derive(fairlane::Routed)]
#[fairlane(lane = "__fairlane_Lane")]
enum Job {
  One(u8),
}

fn main() {}
