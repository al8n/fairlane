#[derive(fairlane::Routed)]
enum Job {
  One(#[fairlane(express)] u8),
}

fn main() {}
