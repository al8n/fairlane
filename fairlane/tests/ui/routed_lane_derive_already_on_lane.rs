#[derive(fairlane::Routed)]
#[fairlane(lane(type = "Prio", derive(Clone, fairlane::Lane)))]
enum Job {
  One(u8),
}

fn main() {}
