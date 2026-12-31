//! The search of a new team gives the best one of all the groups.

use super::*;

/// The numbers of one random cell (`SplitMix64`).
fn draw(state: &mut u64, end: usize) -> usize {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    usize::try_from(z % end as u64).expect("small")
}

/// Every group of `size` machines of `machines`.
fn groups(machines: &[MachineId], size: usize) -> Vec<Vec<MachineId>> {
    if size == 0 {
        return vec![Vec::new()];
    }
    let with_first = machines.iter().enumerate().flat_map(|(rank, first)| {
        let rest = groups(&machines[rank + 1..], size - 1).into_iter();
        rest.map(|mut group| {
            group.push(*first);
            group
        })
    });
    with_first.collect()
}

/// The members of the best team, by a look at every group.
fn best(
    loads: &Loads,
    teams: &BTreeSet<Team>,
    usage: &Usage,
    members: usize,
) -> Option<Vec<MachineId>> {
    let rank = |machine: &MachineId| (usage.teams(*machine), loads.members(*machine), *machine);
    let first = loads.answering().min_by_key(rank)?;
    let others: Vec<MachineId> = loads.answering().filter(|other| *other != first).collect();
    let score = |others: Vec<MachineId>| {
        let used: usize = others.iter().map(|other| usage.teams(*other)).sum();
        let load: usize = others.iter().map(|other| loads.members(*other)).sum();
        let mut members = others;
        members.push(first);
        members.sort_unstable();
        let shared = pairs(&members).map(|(one, other)| usage.shared(one, other));
        (shared.sum::<usize>(), used, load, members)
    };
    let known = |on: &Vec<MachineId>| teams.iter().any(|team| team.members == *on);
    let all = groups(&others, members - 1).into_iter().map(score);
    let (.., members) = all.filter(|(.., on)| !known(on)).min()?;
    Some(members)
}

#[test]
fn a_new_team_is_the_best_of_all_the_groups() {
    let mut none = 0;
    for seed in 0..1500 {
        let mut state = seed;
        let mut draw = |end| draw(&mut state, end);
        let (count, members) = (3 + draw(9), 1 + draw(5));
        // Few different loads, so that many groups are equal.
        let loads = Loads::of_stores((0..count).map(|on| {
            let on = MachineId(on as u64);
            (on, draw(8) > 0, draw(3))
        }));
        let all = groups(&loads.0.keys().copied().collect::<Vec<_>>(), members);
        let all: Vec<Team> = all
            .into_iter()
            .map(|on| Team::new(on, Vec::new()))
            .collect();
        let few = 1 + draw(6);
        let teams = all.iter().filter(|_| draw(few) == 0).cloned();
        let teams: BTreeSet<Team> = teams.collect();
        let every: BTreeSet<_> = all.iter().filter(|_| draw(4) == 0).collect();
        let every = every.into_iter().chain(&teams);
        let usage = Usage::new(&teams, &every.map(|team| team.members.clone()).collect());

        let new = build(&loads, &teams, &usage, members).map(|team| team.members);

        assert_eq!(new, best(&loads, &teams, &usage, members), "seed {seed}");
        none += usize::from(new.is_none());
    }
    assert!((1..1000).contains(&none), "{none} cells with no new team");
}
