#[derive(fairlane::Routed)]
#[fairlane(lane(type = "Prio", derive = "Ord"))]
enum Job {
  One(u8),
}

fn main() {}
