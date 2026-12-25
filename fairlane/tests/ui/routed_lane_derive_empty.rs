#[derive(fairlane::Routed)]
#[fairlane(lane(type = "Prio", derive()))]
enum Job {
  One(u8),
}

fn main() {}
