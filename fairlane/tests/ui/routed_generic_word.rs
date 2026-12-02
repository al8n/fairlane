#[derive(fairlane::Routed)]
enum Job<#[fairlane(express)] T> {
  One(T),
}

fn main() {}
