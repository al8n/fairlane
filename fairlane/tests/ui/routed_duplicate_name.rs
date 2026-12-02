#[derive(fairlane::Routed)]
enum Job {
  #[fairlane(name = "x")]
  One(u8),
  #[fairlane(name = "x")]
  Two { count: u32 },
}

fn main() {}
