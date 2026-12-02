#[derive(fairlane::Routed)]
#[fairlane(urgent, early)]
enum Job {
  One(u8),
}

fn main() {}
