#[derive(fairlane::Routed)]
enum Job {
  Interactive(u32),
  #[fairlane(express)]
  Wake,
}

fn main() {}
