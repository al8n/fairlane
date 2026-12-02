struct Slot<const N: usize>;

#[derive(fairlane::Routed)]
enum Job<const JobLane: usize> {
  Work(Slot<JobLane>),
}

fn main() {}
