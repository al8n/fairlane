#[derive(fairlane::Routed)]
#[fairlane(lane = 7)]
enum Job {
  One(u8),
}

#[derive(fairlane::Routed)]
#[fairlane(lane(type = 8))]
enum Task {
  One(u8),
}

fn main() {}
