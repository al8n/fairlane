#[derive(fairlane::Routed)]
#[fairlane(lane(type = "Prio<u8>"))]
enum Job {
  One(u8),
}

fn main() {}
