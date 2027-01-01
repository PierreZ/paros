//! Runs seeds of the cell by hand and in the nightly.
//!
//! - `cell run <level> <seeds>`: new seeds at one level (`calm`, `reboot`,
//!   `messages`, `cuts`, `longdown`, `wipe`, `tornwrite`, `rot`, `top`).
//! - `cell canary <level> <seeds>`: each seed two times, to see that a seed
//!   replays. `cell canary-waves <level> <seeds>` does it in waves.
//! - `cell replaces <level> <seeds>`: seeds where every first machine loses its
//!   disk in turn. `cell replay-replaces <level> <seed>` replays one.
//! - `cell beside <level> <seeds>`: two cells in one run ([`Campaign::beside`]).
//!   `cell replay-beside <level> <seed>` replays one.
//! - `cell shipped-stores <level> <seeds>`: machines whose stores have the file
//!   sizes that parosd ships ([`Campaign::on_shipped_stores`]).
//!   `cell replay-shipped-stores <level> <seed>` replays one.
//! - `cell waves <level> <seeds>`: seeds whose faults come in waves, so that
//!   they strike a controller that serves. It fails also when no window of
//!   faults opened on such a controller.
//! - `cell aimed <level> <seeds>`: seeds in waves where the fault engine
//!   restarts and wipes no machine ([`Campaign::aimed`]). `cell replay-aimed <level> <seed>` replays one.
//! - `cell replay <level> <seed>`: one seed that a report named, and
//!   `cell replay-waves <level> <seed>` when the report says `waves`.
//! - `cell pair <level> <seed>`: one seed with the numbers of the machines and
//!   without them ([`Campaign::parts`]). Both runs must go the same way.
//! - `cell judge <report>...`: reads the reports of the runs of a night, and
//!   fails when no seed reached a count of [`must_reach`]. `cell judge --sum
//!   <sum> <report>...` also writes how many seeds reached each count to the file
//!   `sum`, for `nightly history` of journal-sim.
//! - `cell <command> <level> <seeds> <machines>`: a cell of that many machines.
//! - `cell <break> <level> <seeds>`: machines that break a rule. A red seed is
//!   expected. The breaks: `format-again`, `older-manifest`, `loses-manifest`,
//!   `loses-store`, `no-diskless`, `waits-for-seat`, `two-proxy-leaders`,
//!   `two-replicas`, `replica-formats-again`, `past-the-edge`,
//!   `init-trusts-machines`, `init-trusts-plan`,
//!   `matchmakers-stay`, `retires-nodes`, `stops-reading`, `leads-without-term`,
//!   `leads-late`, `leads-with-no-beat`, `stops-on-refusal`, `new-id-on-repeat`,
//!   `never-silent`, `health-hides-task`, `health-trusts-address`,
//!   `status-trusts-silence`, `status-trusts-address`,
//!   `status-keeps-controller`, `status-keeps-members`, `status-forgets-lost`,
//!   `status-forgets-roles`, `status-keeps-lost-spares`, `status-keeps-records`,
//!   `status-miscounts-records`,
//!   `status-mistakes-the-writer`, `status-mistakes-the-wait`, `status-forgets-the-time`,
//!   `status-mixes-namespaces`, `status-has-no-limit`, `registers-unasked`, `chain-keeps-its-end`,
//!   `chain-trusts-silence`, `appends-again`, `claims-with-one-id`, `forgets-the-claim`,
//!   `never-truncates`, `truncates-at-once`,
//!   `stops-with-no-fault`, `never-seats`, `passes-over-a-record`,
//!   `never-replaces`, `never-balances`, `gives-no-spare`, `deletes-former-stores`, `never-books`, `few-spares`, `books-lost`,
//!   `opens-old`,
//!   `opens-by-name-alone`, `lists-an-old-state`, `stores-another-value`,
//!   `forgets-a-record`, `init-changes-the-plan`, `serves-any-cell`,
//!   `forgets-the-namespace`, `serves-any-owner`, `writes-to-any-owner`,
//!   `names-no-cell`, `status-mistakes-the-cell`,
//!   `status-forgets-another-cell`,
//!   `takes-again-at-once`, `never-settles`, `never-resigns`, `two-records`,
//!   `takes-out-too-early`, `never-lets-go`, `deletes-retired-stores`,
//!   `shares-names`, `places-too-early`, `leaves-declared`,
//!   `forgets-a-store`, `keeps-a-call`, `keeps-a-lead`, `hides-a-wait`,
//!   `hides-the-controller`, `load-of-two-windows`, `load-says-zero`,
//!   `status-hides-the-load`, `status-keeps-the-load`, `writes-the-load`.

use std::process::ExitCode;

use journal_sim::level::Level;
use journal_sim::night;
use parosd_sim::campaign::Campaign;
use parosd_sim::must_reach;
use parosd_sim::planted::Break;
use parosd_sim::program::STRIKES;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [command, files @ ..] = args.as_slice()
        && command == "judge"
        && !files.is_empty()
    {
        return match files {
            [flag, sum, files @ ..] if flag == "--sum" => judge(files, Some(sum)),
            files => judge(files, None),
        };
    }
    if let [command, level, seed] = args.as_slice()
        && command == "pair"
        && let Some((level, seed)) = level_of(level).zip(seed.parse().ok())
    {
        return pair(level, seed);
    }
    let campaign = match args.as_slice() {
        [command, level, number] => campaign(command, level, number),
        [command, level, number, machines] => {
            let machines = machines.parse().ok();
            let campaign = campaign(command, level, number);
            campaign.and_then(|campaign| Some(campaign.machines(machines?)))
        }
        _ => None,
    };
    let Some(campaign) = campaign else {
        eprintln!(
            "usage: cell run|beside|shipped-stores|waves|aimed|replaces|canary|canary-waves|format-again|older-manifest|loses-manifest|loses-store\
             |no-diskless|waits-for-seat|two-proxy-leaders|two-replicas|replica-formats-again\
             |past-the-edge|init-trusts-machines|init-trusts-plan|matchmakers-stay|retires-nodes|stops-reading\
             |leads-without-term|leads-late|leads-with-no-beat\
             |stops-on-refusal|new-id-on-repeat|never-silent\
             |health-hides-task|health-trusts-address\
             |status-trusts-silence|status-trusts-address|status-keeps-controller\
             |status-keeps-members|status-forgets-lost|status-forgets-roles\
             |status-keeps-lost-spares|status-keeps-records\
             |status-miscounts-records\
             |status-mistakes-the-writer|status-mistakes-the-wait|status-forgets-the-time|status-mixes-namespaces|status-has-no-limit\
             |registers-unasked|chain-keeps-its-end|chain-trusts-silence\
             |appends-again|claims-with-one-id|forgets-the-claim\
             |never-truncates|truncates-at-once|stops-with-no-fault\
             |never-seats|passes-over-a-record|never-replaces|never-balances|gives-no-spare|deletes-former-stores|never-books|stops-after-the-faults|few-spares|books-lost|opens-old\
             |opens-by-name-alone|lists-an-old-state|stores-another-value|forgets-a-record\
             |init-changes-the-plan|serves-any-cell|names-no-cell\
             |forgets-the-namespace|serves-any-owner|writes-to-any-owner\
             |status-mistakes-the-cell|status-forgets-another-cell\
             |takes-again-at-once|never-settles\
             |never-resigns|two-records|takes-out-too-early|never-lets-go|deletes-retired-stores|shares-names|places-too-early|leaves-declared\
             |forgets-a-store|keeps-a-call|keeps-a-lead|hides-a-wait|hides-the-controller\
             |load-of-two-windows|load-says-zero|status-hides-the-load|status-keeps-the-load|writes-the-load \
             <level> <seeds> [<machines>] \
             | cell replay|replay-beside|replay-shipped-stores|replay-waves|replay-aimed|replay-replaces <level> <seed> [<machines>] \
             | cell pair <level> <seed> \
             | cell judge [--sum <sum>] <report>..."
        );
        return ExitCode::FAILURE;
    };
    let report = campaign.run();
    print!("{}", report.text());
    let has_struck = report.counts.contains_key(STRIKES);
    let needs_strike = args[0] == "waves";
    if needs_strike && !has_struck {
        println!("no run has: {STRIKES}");
    }
    if report.is_green() && (has_struck || !needs_strike) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Reads the report of each run of a night. It is red when no run reached a count
/// of [`must_reach`]. It writes how many seeds reached each one to `sum` when it is
/// given.
fn judge(files: &[String], sum: Option<&String>) -> ExitCode {
    let reports = files.iter().map(|file| {
        let text = std::fs::read_to_string(file);
        let text = text.map_err(|error| format!("cannot read {file}: {error}"))?;
        Ok((file.clone(), text))
    });
    let reports: Result<Vec<_>, String> = reports.collect();
    let judged = reports.and_then(|reports| {
        let reach = must_reach::seeds_of(&reports)?;
        sum.map_or(Ok(()), |sum| night::write(sum, &reach))?;
        Ok(reach)
    });
    let reach = match judged {
        Ok(reach) => reach,
        Err(why) => {
            eprintln!("{why}");
            return ExitCode::FAILURE;
        }
    };
    let unreached = reach.sites.iter().filter(|(_, seeds)| **seeds == 0);
    let unreached: Vec<_> = unreached.map(|(one, _)| one).collect();
    for one in &unreached {
        println!("UNREACHED {one}");
    }
    if unreached.is_empty() {
        println!("the cell reached every count of the list");
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn level_of(name: &str) -> Option<Level> {
    let named = |known: &Level| format!("{known:?}").to_lowercase() == name;
    Level::ALL.into_iter().find(named)
}

fn pair(level: Level, seed: u64) -> ExitCode {
    match Campaign::new(level, 1).parts(seed) {
        Ok(None) => {
            println!("{level:?} {seed}: both runs went the same way");
            ExitCode::SUCCESS
        }
        Ok(Some(why)) | Err(why) => {
            println!("{why}");
            ExitCode::FAILURE
        }
    }
}

fn campaign(command: &str, level: &str, number: &str) -> Option<Campaign> {
    let level = level_of(level)?;
    let number: u64 = number.parse().ok()?;
    let seeds = usize::try_from(number).unwrap_or(usize::MAX);
    match command {
        "run" => Some(Campaign::new(level, seeds)),
        "waves" => Some(Campaign::new(level, seeds).in_waves()),
        "aimed" => Some(Campaign::new(level, seeds).aimed()),
        "replay-aimed" => Some(Campaign::new(level, 1).aimed().replay(number)),
        "replaces" => Some(Campaign::new(level, seeds).replaces()),
        "replay-replaces" => Some(Campaign::new(level, 1).replaces().replay(number)),
        "beside" => Some(Campaign::new(level, seeds).beside()),
        "replay-beside" => Some(Campaign::new(level, 1).beside().replay(number)),
        "shipped-stores" => Some(Campaign::new(level, seeds).on_shipped_stores()),
        "replay-shipped-stores" => Some(Campaign::new(level, 1).on_shipped_stores().replay(number)),
        "canary" => Some(Campaign::new(level, seeds).check_determinism()),
        "canary-waves" => Some(Campaign::new(level, seeds).in_waves().check_determinism()),
        "replay" => Some(Campaign::new(level, 1).replay(number)),
        "replay-waves" => Some(Campaign::new(level, 1).in_waves().replay(number)),
        _ => {
            let planted = planted(command)?;
            let campaign = Campaign::new(level, seeds);
            let campaign = match planted {
                // Only a cell that lost all its first machines shows the first one. For
                // the second one, a controller must serve while a machine is back on a new
                // disk and did not register.
                Break::InitTrustsPlan | Break::HealthTrustsAddress => campaign.replaces(),
                Break::NamesNoCell
                | Break::ServesAnyCell
                | Break::ForgetsTheMap
                | Break::CreatesForAnyCell
                | Break::KeepsItsMap
                | Break::StatusMistakesTheCell
                | Break::StatusForgetsAnotherCell => campaign.beside(),
                // The work of a run in waves has its limit from the last window.
                Break::StopsAfterTheFaults => campaign.in_waves(),
                _ => campaign,
            };
            Some(campaign.plant(planted))
        }
    }
}

/// The break that `name` names.
fn planted(name: &str) -> Option<Break> {
    Some(match name {
        "format-again" => Break::FormatAgain,
        "older-manifest" => Break::OlderManifest,
        "loses-manifest" => Break::LosesManifest,
        "loses-store" => Break::LosesStore,
        "no-diskless" => Break::NoDiskless,
        "waits-for-seat" => Break::WaitsForSeat,
        "two-proxy-leaders" => Break::TwoProxyLeaders,
        "replica-formats-again" => Break::ReplicaFormatsAgain,
        "two-replicas" => Break::TwoReplicas,
        "past-the-edge" => Break::PastTheEdge,
        "init-trusts-machines" => Break::InitTrustsMachines,
        "init-trusts-plan" => Break::InitTrustsPlan,
        "matchmakers-stay" => Break::MatchmakersStay,
        "retires-nodes" => Break::RetiresNodes,
        "stops-reading" => Break::StopsReading,
        "leads-without-term" => Break::LeadsWithoutTerm,
        "leads-late" => Break::LeadsLate,
        "leads-with-no-beat" => Break::LeadsWithNoBeat,
        "stops-on-refusal" => Break::StopsOnRefusal,
        "new-id-on-repeat" => Break::NewIdOnRepeat,
        "never-silent" => Break::NeverSilent,
        "health-hides-task" => Break::HealthHidesTask,
        "health-trusts-address" => Break::HealthTrustsAddress,
        "names-no-cell" => Break::NamesNoCell,
        "serves-any-cell" => Break::ServesAnyCell,
        "status-mistakes-the-cell" => Break::StatusMistakesTheCell,
        "status-forgets-another-cell" => Break::StatusForgetsAnotherCell,
        "status-trusts-silence" => Break::StatusTrustsSilence,
        "status-trusts-address" => Break::StatusTrustsAddress,
        "status-keeps-controller" => Break::StatusKeepsController,
        "status-keeps-members" => Break::StatusKeepsMembers,
        "status-forgets-lost" => Break::StatusForgetsLostTasks,
        "status-forgets-roles" => Break::StatusForgetsRoles,
        "status-keeps-lost-spares" => Break::StatusKeepsLostSpares,
        "status-keeps-records" => Break::StatusKeepsRecords,
        "status-miscounts-records" => Break::StatusMiscountsRecords,
        "status-mistakes-the-writer" => Break::StatusMistakesTheWriter,
        "status-mistakes-the-wait" => Break::StatusMistakesTheWait,
        "status-forgets-the-time" => Break::StatusForgetsTheTime,
        "status-mixes-namespaces" => Break::StatusMixesNamespaces,
        "status-has-no-limit" => Break::StatusHasNoLimit,
        "registers-unasked" => Break::RegistersUnasked,
        "chain-keeps-its-end" => Break::ChainKeepsItsEnd,
        "chain-trusts-silence" => Break::ChainTrustsSilence,
        "appends-again" => Break::AppendsAgain,
        "claims-with-one-id" => Break::ClaimsWithOneId,
        "forgets-the-claim" => Break::ForgetsTheClaim,
        "never-books" => Break::NeverBooks,
        "stops-after-the-faults" => Break::StopsAfterTheFaults,
        "never-seats" => Break::NeverSeats,
        "passes-over-a-record" => Break::PassesOverARecord,
        "never-replaces" => Break::NeverReplaces,
        "never-balances" => Break::NeverBalances,
        "gives-no-spare" => Break::GivesNoSpare,
        "keeps-moved-tasks" => Break::KeepsMovedTasks,
        "deletes-former-stores" => Break::DeletesFormerStores,
        "few-spares" => Break::FewSpares,
        "books-lost" => Break::BooksLost,
        "opens-old" => Break::OpensOld,
        "takes-again-at-once" => Break::TakesAgainAtOnce,
        "never-settles" => Break::NeverSettles,
        "never-resigns" => Break::NeverResigns,
        "two-records" => Break::TwoRecords,
        "takes-out-too-early" => Break::TakesOutTooEarly,
        "never-lets-go" => Break::NeverLetsGo,
        "takes-out-matchmaker-too-early" => Break::TakesOutMatchmakerTooEarly,
        "never-releases" => Break::NeverReleases,
        "deletes-retired-stores" => Break::DeletesRetiredStores,
        "shares-names" => Break::SharesNames,
        "places-too-early" => Break::PlacesTooEarly,
        "leaves-declared" => Break::LeavesDeclared,
        "never-truncates" => Break::NeverTruncates,
        "truncates-at-once" => Break::TruncatesAtOnce,
        "stops-with-no-fault" => Break::StopsWithNoFault,
        "init-changes-the-plan" => Break::InitChangesThePlan,
        "lists-an-old-state" => Break::ListsAnOldState,
        "forgets-the-namespace" => Break::ForgetsTheNamespace,
        "forgets-the-map" => Break::ForgetsTheMap,
        "creates-for-any-cell" => Break::CreatesForAnyCell,
        "keeps-its-map" => Break::KeepsItsMap,
        "serves-any-owner" => Break::ServesAnyOwner,
        "writes-to-any-owner" => Break::WritesToAnyOwner,
        "opens-by-name-alone" => Break::OpensByNameAlone,
        "stores-another-value" => Break::StoresAnotherValue,
        "forgets-a-record" => Break::ForgetsARecord,
        _ => return wrong_numbers(name),
    })
}

/// The break of the numbers that a machine records, that `name` names.
fn wrong_numbers(name: &str) -> Option<Break> {
    match name {
        "forgets-a-store" => Some(Break::ForgetsAStore),
        "hides-the-controller" => Some(Break::HidesTheController),
        "hides-a-wait" => Some(Break::HidesAWait),
        "keeps-a-lead" => Some(Break::KeepsALead),
        "load-of-two-windows" => Some(Break::LoadOfTwoWindows),
        "status-hides-the-load" => Some(Break::StatusHidesTheLoad),
        "status-keeps-the-load" => Some(Break::StatusKeepsTheLoad),
        "writes-the-load" => Some(Break::WritesTheLoad),
        "load-says-zero" => Some(Break::LoadSaysZero),
        "keeps-a-call" => Some(Break::KeepsACall),
        _ => None,
    }
}
