#[derive(fairlane::Routed)]
#[fairlane(lane = "Prio", lane(type = "Tier"))]
enum Job {
  One(u8),
}

fn main() {}
