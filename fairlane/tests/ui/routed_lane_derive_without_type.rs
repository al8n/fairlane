#[derive(fairlane::Routed)]
#[fairlane(lane(derive(PartialOrd, Ord)))]
enum Job {
  One(u8),
}

fn main() {}
