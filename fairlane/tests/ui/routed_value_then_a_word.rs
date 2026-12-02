#[derive(fairlane::Routed)]
#[fairlane(lane = "Tier".len(), later)]
enum Job {
  One(u8),
}

fn main() {}
