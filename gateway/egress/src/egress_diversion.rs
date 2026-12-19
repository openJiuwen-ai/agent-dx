//! Node-level diversion of sandbox traffic to the data plane.
//!
//! One fixed rule in the node's `nat` table redirects every TCP connection
//! whose source is in the sandbox address range to the port of the data
//! plane's front door. The rule is node state, not sandbox state: it covers
//! every sandbox on the node alike, whether or not the sandbox is
//! access-managed, so a sandbox start installs nothing and a teardown
//! removes nothing. The data plane decides what a diverted connection may
//! do ([`crate::egress_proxy`]): the connection of an access-managed source
//! follows its policies, the connection of a source it does not know is
//! refused.
//!
//! The rule is put in place when the data plane binds — after its front
//! door is listening, before its control socket accepts the first action —
//! and is re-asserted while the data plane serves: a lost rule returns, and
//! a jump that another party's rule precedes goes back to the first
//! position. It is never removed: a data plane that stopped leaves it in
//! place, so the connections it redirects are refused instead of leaving
//! the node directly.
//!
//! While the data plane serves, every re-assertion also observes the
//! rule's health (SE-02): a rule the probe confirms absent, a probe that
//! could not answer, and a rule back in place are distinct verdicts, and
//! failures that persist past both a count and a duration close the
//! [`DiversionHealth`] gate — the input the node control plane reports and
//! acts on, so a bypassed adjudication plane can no longer go unnoticed.
//!
//! [`IptablesDiversion`] programs the rule with the node's `iptables`
//! binary, which sandboxd resolves the same way, so both manage one table:
//!
//! ```text
//! nat PREROUTING, first position:  -j ADX-EGRESS-DIVERSION
//! nat ADX-EGRESS-DIVERSION:        -s <sandbox_cidr> -p tcp -j REDIRECT --to-ports <port>
//! ```
//!
//! `REDIRECT` delivers to the primary address of the interface the packet
//! came in through (the sandbox bridge), so the front door listens on the
//! wildcard address. The dedicated chain keeps the rule apart from the
//! rules of other parties: a start that finds the chain holding another
//! rule (a changed range or port) replaces the chain's content. Only the
//! listing of the parent chain is read, to tell where the jump sits.

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;
use std::time::Duration;

use adx_core::{Error, Result};

/// Chain of the `nat` table that holds the diversion rule.
pub const DIVERSION_CHAIN: &str = "ADX-EGRESS-DIVERSION";

/// Built-in chain the diversion is jumped from.
const PARENT_CHAIN: &str = "PREROUTING";

/// The node-level diversion rule: every TCP connection from the sandbox
/// address range is redirected to `port`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiversionRule {
    network: Ipv4Addr,
    prefix: u8,
    port: u16,
}

impl DiversionRule {
    /// The rule for an IPv4 CIDR and a port. Host bits of the address are
    /// cleared, as `iptables` clears them when it loads a rule.
    pub fn new(sandbox_cidr: &str, port: u16) -> Result<Self> {
        let not_a_cidr = || {
            Error::Invalid(format!(
                "egress sandbox_cidr {sandbox_cidr} is not an IPv4 CIDR"
            ))
        };
        let Some((address, prefix)) = sandbox_cidr.trim().split_once('/') else {
            return Err(not_a_cidr());
        };
        let address: Ipv4Addr = address.trim().parse().map_err(|_| not_a_cidr())?;
        let prefix: u8 = prefix.trim().parse().map_err(|_| not_a_cidr())?;
        if prefix > 32 {
            return Err(not_a_cidr());
        }
        // The mask keeps the network bits. A prefix of 0 would shift by
        // 32, which leaves no network bit: the mask is zero.
        let mask = u32::MAX.checked_shl(u32::from(32 - prefix)).unwrap_or(0);
        Ok(Self {
            network: Ipv4Addr::from(u32::from(address) & mask),
            prefix,
            port,
        })
    }

    /// Network address of the sandbox range.
    pub fn network(&self) -> Ipv4Addr {
        self.network
    }

    /// Prefix length of the sandbox range.
    pub fn prefix(&self) -> u8 {
        self.prefix
    }

    /// Port the connections are redirected to.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The same rule for another port.
    pub fn with_port(self, port: u16) -> Self {
        Self { port, ..self }
    }

    /// The sandbox range as an `iptables` rule spells it.
    pub fn sandbox_cidr(&self) -> String {
        format!("{}/{}", self.network, self.prefix)
    }

    /// The match and the target of the rule, as `iptables` arguments.
    fn rule_args(&self) -> Vec<String> {
        words(&[
            "-s",
            &self.sandbox_cidr(),
            "-p",
            "tcp",
            "-j",
            "REDIRECT",
            "--to-ports",
            &self.port.to_string(),
        ])
    }
}

/// Programs and inspects the node-level diversion.
#[async_trait::async_trait]
pub trait DiversionBackend: Send + Sync {
    /// Whether the rule is in place.
    async fn installed(&self, rule: &DiversionRule) -> Result<bool>;

    /// Put the rule in place. A rule already in place is left untouched; a
    /// rule of another range or port is replaced.
    async fn ensure(&self, rule: &DiversionRule) -> Result<()>;
}

/// One `iptables` invocation.
#[async_trait::async_trait]
pub trait IptablesCommand: Send + Sync {
    async fn run(&self, args: Vec<String>) -> std::io::Result<Output>;
}

/// Runs the `iptables` binary.
struct BinaryCommand(PathBuf);

#[async_trait::async_trait]
impl IptablesCommand for BinaryCommand {
    async fn run(&self, args: Vec<String>) -> std::io::Result<Output> {
        tokio::process::Command::new(&self.0)
            .args(&args)
            .output()
            .await
    }
}

/// The diversion programmed through `iptables`.
pub struct IptablesDiversion {
    command: Arc<dyn IptablesCommand>,
}

impl Default for IptablesDiversion {
    /// Resolve `iptables` on `PATH`, as sandboxd does, so the two manage
    /// the same table.
    fn default() -> Self {
        Self::with_program("iptables")
    }
}

impl IptablesDiversion {
    /// Program the rule with one `iptables` binary.
    pub fn with_program(program: impl AsRef<Path>) -> Self {
        Self::with_command(Arc::new(BinaryCommand(program.as_ref().to_path_buf())))
    }

    fn with_command(command: Arc<dyn IptablesCommand>) -> Self {
        Self { command }
    }

    /// Run one invocation against the `nat` table. `-w` makes `iptables`
    /// wait for a lock another caller (sandboxd) holds.
    async fn output(&self, args: &[String]) -> Result<Output> {
        let mut invocation = words(&["-w", "5", "-t", "nat"]);
        invocation.extend_from_slice(args);
        self.command
            .run(invocation)
            .await
            .map_err(|error| unavailable(args, &error.to_string()))
    }

    /// Whether an invocation that asks about a rule or a chain found it:
    /// `iptables` answers 1 when it did not.
    async fn holds(&self, args: &[String]) -> Result<bool> {
        let output = self.output(args).await?;
        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err(failed(args, &output)),
        }
    }

    /// Run one invocation that changes the table.
    async fn apply(&self, args: &[String]) -> Result<()> {
        self.complete(args).await.map(|_| ())
    }

    /// Run one invocation that succeeds, and return what it printed.
    async fn complete(&self, args: &[String]) -> Result<String> {
        let output = self.output(args).await?;
        if !output.status.success() {
            return Err(failed(args, &output));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    /// Create the chain when it is missing, and tell whether it was there
    /// already.
    async fn chain(&self) -> Result<bool> {
        let create = words(&["-N", DIVERSION_CHAIN]);
        let output = self.output(&create).await?;
        if output.status.success() {
            return Ok(false);
        }
        // The same answer serves for a chain that exists and for one that
        // could not be created; listing it tells the two apart.
        if output.status.code() == Some(1) && self.holds(&words(&["-S", DIVERSION_CHAIN])).await? {
            return Ok(true);
        }
        Err(failed(&create, &output))
    }

    fn rule_in_chain(rule: &DiversionRule) -> Vec<String> {
        let mut args = words(&["-C", DIVERSION_CHAIN]);
        args.extend(rule.rule_args());
        args
    }

    fn jump() -> Vec<String> {
        words(&["-C", PARENT_CHAIN, "-j", DIVERSION_CHAIN])
    }

    fn insert_jump() -> Vec<String> {
        words(&["-I", PARENT_CHAIN, "1", "-j", DIVERSION_CHAIN])
    }

    /// Whether the jump is the first rule of the parent chain. `iptables`
    /// tells the position of a rule only in a listing, where comments may
    /// precede the rules.
    async fn jump_is_first(&self) -> Result<bool> {
        let listing = self.complete(&words(&["-S", PARENT_CHAIN])).await?;
        let first = listing
            .lines()
            .find_map(|line| line.strip_prefix("-A ").map(str::trim));
        Ok(first == Some(format!("{PARENT_CHAIN} -j {DIVERSION_CHAIN}").as_str()))
    }
}

#[async_trait::async_trait]
impl DiversionBackend for IptablesDiversion {
    /// The rule is in place when the chain holds it and the parent chain
    /// jumps to it. A missing chain means that no rule is in place:
    /// `iptables` cannot even ask about a jump to it.
    async fn installed(&self, rule: &DiversionRule) -> Result<bool> {
        if !self.holds(&words(&["-S", DIVERSION_CHAIN])).await? {
            return Ok(false);
        }
        if !self.holds(&Self::jump()).await? {
            return Ok(false);
        }
        self.holds(&Self::rule_in_chain(rule)).await
    }

    async fn ensure(&self, rule: &DiversionRule) -> Result<()> {
        if !self.installed(rule).await? {
            let existed = self.chain().await?;
            if !self.holds(&Self::rule_in_chain(rule)).await? {
                // Only a chain left by an earlier start holds another rule.
                if existed {
                    self.apply(&words(&["-F", DIVERSION_CHAIN])).await?;
                }
                let mut add = words(&["-A", DIVERSION_CHAIN]);
                add.extend(rule.rule_args());
                self.apply(&add).await?;
            }
            if !self.holds(&Self::jump()).await? {
                // First position: no other decision of the table handles a
                // sandbox's connection before the diversion does.
                return self.apply(&Self::insert_jump()).await;
            }
        }
        // A rule another party inserted before the jump decides a sandbox's
        // connection first. The jump goes back to the first position.
        if self.jump_is_first().await? {
            return Ok(());
        }
        self.apply(&words(&["-D", PARENT_CHAIN, "-j", DIVERSION_CHAIN]))
            .await?;
        self.apply(&Self::insert_jump()).await
    }
}

/// What one maintenance attempt could tell about the rule (SE-02). The
/// distinction is the detector's own anti-false-positive: a rule the probe
/// confirmed absent is not the same as a probe that could not answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiversionVerdict {
    /// The rule is in place.
    InPlace,
    /// The probe answered and the rule is not in place.
    Missing,
    /// The probe itself could not answer.
    Unknown,
}

impl DiversionVerdict {
    /// Whether the attempt ended with the rule confirmed in place.
    fn in_place(self) -> bool {
        matches!(self, DiversionVerdict::InPlace)
    }
}

/// The observed health of the node diversion (SE-02): the latest verdict,
/// the streak of failing attempts, and the gate that closes only when
/// failures persist past both a count and a duration — the pattern of the
/// node's sandboxd health gate, so a transient loss repairs within one
/// attempt without closing anything.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiversionHealthState {
    /// Verdict of the latest attempt; `None` before the first one.
    pub verdict: Option<DiversionVerdict>,
    /// Consecutive attempts that did not confirm the rule.
    pub consecutive_failures: u32,
    /// Unix epoch milliseconds of the first failing attempt of the streak.
    pub failing_since_unix_ms: Option<u64>,
    /// The gate: `false` once the streak passed both thresholds.
    pub verified: bool,
}

/// The node diversion's health, updated by the maintenance loop and read
/// by the control contract.
pub struct DiversionHealth {
    state: tokio::sync::watch::Sender<DiversionHealthState>,
    failure_threshold: u32,
    failure_duration: Duration,
}

impl DiversionHealth {
    /// A gate that closes after `failure_threshold` consecutive failing
    /// attempts that span at least `failure_duration`.
    pub fn new(failure_threshold: u32, failure_duration: Duration) -> Result<Self> {
        if failure_threshold == 0 || failure_duration.is_zero() {
            return Err(Error::Invalid(
                "diversion health failure threshold and duration must be positive".into(),
            ));
        }
        let (state, _) = tokio::sync::watch::channel(DiversionHealthState {
            verdict: None,
            consecutive_failures: 0,
            failing_since_unix_ms: None,
            verified: true,
        });
        Ok(Self {
            state,
            failure_threshold,
            failure_duration,
        })
    }

    /// The current state.
    pub fn state(&self) -> DiversionHealthState {
        self.state.borrow().clone()
    }

    /// A receiver that steps on every state change.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<DiversionHealthState> {
        self.state.subscribe()
    }

    /// Record one maintenance verdict. Returns the state after the update.
    fn observe(&self, verdict: DiversionVerdict) -> DiversionHealthState {
        let now = now_millis();
        self.state.send_modify(|state| {
            state.verdict = Some(verdict);
            if verdict.in_place() {
                state.consecutive_failures = 0;
                state.failing_since_unix_ms = None;
                state.verified = true;
            } else {
                state.consecutive_failures = state.consecutive_failures.saturating_add(1);
                let since = *state.failing_since_unix_ms.get_or_insert(now);
                state.verified = state.consecutive_failures < self.failure_threshold
                    || Duration::from_millis(now.saturating_sub(since)) < self.failure_duration;
            }
        });
        self.state()
    }
}

/// The node-level diversion of one data plane.
pub struct NodeDiversion {
    backend: Arc<dyn DiversionBackend>,
    rule: DiversionRule,
    health: Arc<DiversionHealth>,
}

impl NodeDiversion {
    /// Put the rule in place. `health` receives every maintenance verdict
    /// from the moment of this successful install, which is itself the
    /// first confirmation.
    pub async fn install(
        backend: Arc<dyn DiversionBackend>,
        rule: DiversionRule,
        health: Arc<DiversionHealth>,
    ) -> Result<Self> {
        backend.ensure(&rule).await?;
        Ok(Self {
            backend,
            rule,
            health,
        })
    }

    /// The rule in place.
    pub fn rule(&self) -> DiversionRule {
        self.rule
    }

    /// The health observed by maintenance (SE-02).
    pub fn health(&self) -> &Arc<DiversionHealth> {
        &self.health
    }

    /// One maintenance attempt: repair, then verify. A repair that ran
    /// without error confirmed the whole gate — the rule, the jump and the
    /// jump's first position — so a probe that answers "in place" after a
    /// failed repair cannot confirm the position and counts as unknown.
    async fn attempt(&self) -> (Result<()>, DiversionVerdict) {
        let repaired = self.reassert().await;
        let verdict = match self.backend.installed(&self.rule).await {
            Ok(true) if repaired.is_ok() => DiversionVerdict::InPlace,
            Ok(false) => DiversionVerdict::Missing,
            _ => DiversionVerdict::Unknown,
        };
        (repaired, verdict)
    }

    /// Put the rule back in place.
    pub async fn reassert(&self) -> Result<()> {
        self.backend.ensure(&self.rule).await
    }

    /// Re-assert the rule every `every` and observe its health (SE-02). An
    /// attempt that fails is logged — with the verdict that separates a
    /// confirmed absent rule from a probe that could not answer — and
    /// repeated at the next tick, so the rule stays out of place only
    /// until `iptables` answers again. The health gate closes only when
    /// failing attempts persist past both the count and the duration, and
    /// reopens with the first confirming attempt.
    pub async fn maintain(&self, every: Duration) {
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let before = self.health.state();
            let (repaired, verdict) = self.attempt().await;
            let after = self.health.observe(verdict);
            if let Err(error) = repaired {
                adx_observability::error!(
                    %error,
                    chain = DIVERSION_CHAIN,
                    verdict = ?verdict,
                    sandbox_cidr = %self.rule.sandbox_cidr(),
                    port = self.rule.port(),
                    "egress node diversion is not in place; sandbox traffic bypasses the data plane"
                );
            } else if !verdict.in_place() {
                // The repair reported success while the probe could not
                // confirm the rule: the health state carries the verdict.
                adx_observability::warn!(
                    chain = DIVERSION_CHAIN,
                    verdict = ?verdict,
                    "egress node diversion could not be confirmed"
                );
            }
            if before.verified && !after.verified {
                adx_observability::error!(
                    chain = DIVERSION_CHAIN,
                    verdict = ?verdict,
                    consecutive_failures = after.consecutive_failures,
                    "egress node diversion is not verifiable; the health gate closed"
                );
            } else if !before.verified && after.verified {
                adx_observability::info!(
                    chain = DIVERSION_CHAIN,
                    "egress node diversion is verifiable again; the health gate reopened"
                );
            }
        }
    }
}

fn words(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_owned()).collect()
}

/// Unix epoch milliseconds, for the health state's failing-since stamp.
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// The invocation an error message names.
fn invocation(args: &[String]) -> String {
    args.join(" ")
}

fn unavailable(args: &[String], error: &str) -> Error {
    Error::Unavailable(format!(
        "egress diversion: iptables {} could not run: {error}",
        invocation(args)
    ))
}

fn failed(args: &[String], output: &Output) -> Error {
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    Error::Unavailable(format!(
        "egress diversion: iptables {} failed: {}",
        invocation(args),
        diagnostic.trim()
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::{HashMap, VecDeque};
    use std::os::unix::process::ExitStatusExt;
    use std::sync::Mutex;

    const RANGE: &str = "10.233.16.0/20";
    const NAT: &str = "-w 5 -t nat";
    const JUMP_CHECK: &str = "-C PREROUTING -j ADX-EGRESS-DIVERSION";
    const CHAIN_LIST: &str = "-S ADX-EGRESS-DIVERSION";
    const PARENT_LIST: &str = "-S PREROUTING";
    /// How the rule is asked about inside the diversion chain.
    const RULE_CHECK: &str =
        "-C ADX-EGRESS-DIVERSION -s 10.233.16.0/20 -p tcp -j REDIRECT --to-ports";

    fn rule(port: u16) -> DiversionRule {
        DiversionRule::new(RANGE, port).unwrap()
    }

    /// How one invocation fails.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Failure {
        /// The binary cannot run.
        MissingBinary,
        /// The binary refuses the request.
        Refused,
        /// The binary answers 1 without doing what was asked.
        NotDone,
    }

    /// The `nat` table of a node as `iptables` keeps it, answering the way
    /// `iptables` 1.8.10 does (legacy and nf_tables alike): 0 when the
    /// request held, 1 when the chain or the rule it names is absent, 2
    /// for a request it refuses.
    pub(crate) struct Table {
        chains: Mutex<HashMap<String, Vec<Vec<String>>>>,
        calls: Mutex<Vec<String>>,
        /// Failures of the next invocations, in order; `None` for an
        /// invocation the binary answers normally.
        failures: Mutex<VecDeque<Option<Failure>>>,
    }

    impl Table {
        /// A table holding only the built-in `PREROUTING` chain.
        fn new() -> Arc<Self> {
            Arc::new(Self {
                chains: Mutex::new(HashMap::from([(PARENT_CHAIN.to_owned(), Vec::new())])),
                calls: Mutex::new(Vec::new()),
                failures: Mutex::new(VecDeque::new()),
            })
        }

        pub(crate) fn calls(&self) -> Vec<String> {
            self.calls
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .clone()
        }

        pub(crate) fn forget_calls(&self) {
            self.calls
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .clear();
        }

        /// Fail the next `count` invocations the given way.
        pub(crate) fn fail_next(&self, failure: Failure, count: usize) {
            self.fail_later(0, failure, count);
        }

        /// Fail invocations `skip + 1 ..= skip + count` the given way.
        fn fail_later(&self, skip: usize, failure: Failure, count: usize) {
            let mut failures = self
                .failures
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            failures.extend(std::iter::repeat_n(None, skip));
            failures.extend(std::iter::repeat_n(Some(failure), count));
        }

        /// The rules of one chain, each spelled out.
        pub(crate) fn rules(&self, chain: &str) -> Vec<String> {
            self.chains
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .get(chain)
                .map(|rules| rules.iter().map(|rule| rule.join(" ")).collect())
                .unwrap_or_default()
        }

        /// Change the table the way a party other than the diversion does.
        fn edit(&self, change: impl FnOnce(&mut HashMap<String, Vec<Vec<String>>>)) {
            let mut chains = self
                .chains
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            change(&mut chains);
        }

        /// Remove every rule of one chain, as a flush of the table does.
        fn flush(&self, chain: &str) {
            self.edit(|chains| {
                if let Some(rules) = chains.get_mut(chain) {
                    rules.clear();
                }
            });
        }
    }

    fn answer(code: i32, stderr: &str) -> Output {
        Output {
            // A wait status carries the exit code above its low byte.
            status: ExitStatusExt::from_raw(code << 8),
            stdout: Vec::new(),
            stderr: stderr.as_bytes().to_vec(),
        }
    }

    #[async_trait::async_trait]
    impl IptablesCommand for Table {
        async fn run(&self, args: Vec<String>) -> std::io::Result<Output> {
            self.calls
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(args.join(" "));
            let failure = self
                .failures
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .pop_front()
                .flatten();
            match failure {
                Some(Failure::MissingBinary) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "No such file or directory (os error 2)",
                    ));
                }
                Some(Failure::Refused) => return Ok(answer(2, "iptables: Port `99999' not valid")),
                Some(Failure::NotDone) => {
                    return Ok(answer(1, "iptables: Permission denied (you must be root)"));
                }
                None => {}
            }
            // The request follows `-w 5 -t nat`: an action, the chain it
            // names and the rest of the rule.
            let [action, subject, rest @ ..] = &args[4..] else {
                return Ok(answer(2, "unknown request"));
            };
            let rest = rest.to_vec();
            let mut chains = self
                .chains
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let absent = || answer(1, "iptables: No chain/target/match by that name.");
            // A jump to a chain that is missing cannot be loaded: `iptables`
            // refuses the request instead of reporting the rule absent.
            // Built-in targets load without a chain.
            const BUILT_IN: [&str; 7] = [
                "ACCEPT",
                "DROP",
                "RETURN",
                "REDIRECT",
                "DNAT",
                "SNAT",
                "MASQUERADE",
            ];
            let unloaded = rest
                .iter()
                .position(|word| word == "-j")
                .and_then(|at| rest.get(at + 1))
                .is_some_and(|target| {
                    !chains.contains_key(target) && !BUILT_IN.contains(&target.as_str())
                });
            match action.as_str() {
                "-N" => {
                    if chains.contains_key(subject) {
                        return Ok(answer(1, "iptables: Chain already exists."));
                    }
                    chains.insert(subject.to_owned(), Vec::new());
                    Ok(answer(0, ""))
                }
                // A listing names the chain, then its rules in order.
                "-S" => match chains.get(subject) {
                    Some(rules) => {
                        let mut listing = String::from(
                            "# Warning: iptables-legacy tables present, use iptables-legacy to see them\n",
                        );
                        listing.push_str(&format!("-N {subject}\n"));
                        for rule in rules {
                            listing.push_str(&format!("-A {subject} {}\n", rule.join(" ")));
                        }
                        Ok(Output {
                            stdout: listing.into_bytes(),
                            ..answer(0, "")
                        })
                    }
                    None => Ok(absent()),
                },
                "-F" => match chains.get_mut(subject) {
                    Some(rules) => {
                        rules.clear();
                        Ok(answer(0, ""))
                    }
                    None => Ok(absent()),
                },
                "-C" if unloaded => Ok(answer(2, "iptables: Couldn't load target")),
                "-C" => match chains.get(subject) {
                    None => Ok(absent()),
                    Some(rules) if rules.contains(&rest) => Ok(answer(0, "")),
                    Some(_) => Ok(answer(
                        1,
                        "iptables: Bad rule (does a matching rule exist in that chain?).",
                    )),
                },
                // The diversion deletes the first rule that matches.
                "-D" => match chains.get_mut(subject) {
                    Some(rules) if rules.contains(&rest) => {
                        let at = rules.iter().position(|rule| *rule == rest).unwrap();
                        rules.remove(at);
                        Ok(answer(0, ""))
                    }
                    Some(_) => Ok(answer(
                        1,
                        "iptables: Bad rule (does a matching rule exist in that chain?).",
                    )),
                    None => Ok(absent()),
                },
                "-A" => match chains.get_mut(subject) {
                    Some(rules) => {
                        rules.push(rest);
                        Ok(answer(0, ""))
                    }
                    None => Ok(absent()),
                },
                // The diversion inserts at the first position only.
                "-I" if rest.first().map(String::as_str) == Some("1") => {
                    match chains.get_mut(subject) {
                        Some(rules) => {
                            rules.insert(0, rest[1..].to_vec());
                            Ok(answer(0, ""))
                        }
                        None => Ok(absent()),
                    }
                }
                _ => Ok(answer(2, "unknown request")),
            }
        }
    }

    /// The diversion over a table holding only `PREROUTING`.
    fn fresh() -> (IptablesDiversion, Arc<Table>) {
        let table = Table::new();
        (IptablesDiversion::with_command(table.clone()), table)
    }

    /// The jump as it sits in `PREROUTING`.
    fn jump() -> String {
        format!("-j {DIVERSION_CHAIN}")
    }

    #[test]
    fn a_rule_clears_host_bits_and_rejects_what_is_not_a_cidr() {
        let rule = DiversionRule::new(" 10.233.16.1/20 ", 19004).unwrap();
        assert_eq!(rule.network(), Ipv4Addr::new(10, 233, 16, 0));
        assert_eq!(rule.prefix(), 20);
        assert_eq!(rule.sandbox_cidr(), RANGE);
        assert_eq!(rule.port(), 19004);
        let host = DiversionRule::new("10.0.0.7/32", 1).unwrap();
        assert_eq!(host.network(), Ipv4Addr::new(10, 0, 0, 7));
        let everything = DiversionRule::new("10.0.0.7/0", 1).unwrap();
        assert_eq!(everything.network(), Ipv4Addr::UNSPECIFIED);
        assert_eq!(everything.sandbox_cidr(), "0.0.0.0/0");
        for not_a_cidr in [
            "10.233.16.0",
            "10.233.16.0/33",
            "10.233.16.0/x",
            "10.233.16.256/20",
            "fd00::/8",
            "",
        ] {
            assert!(
                matches!(
                    DiversionRule::new(not_a_cidr, 19004),
                    Err(Error::Invalid(message)) if message.contains("sandbox_cidr")
                ),
                "{not_a_cidr}"
            );
        }
    }

    /// A fresh node ends with the jump first in `PREROUTING` and the rule
    /// alone in the diversion chain, after exactly these requests.
    #[tokio::test]
    async fn a_fresh_node_gets_the_chain_the_rule_and_the_jump() {
        let (diversion, table) = fresh();
        assert!(!diversion.installed(&rule(19004)).await.unwrap());
        diversion.ensure(&rule(19004)).await.unwrap();
        assert_eq!(
            table.rules(DIVERSION_CHAIN),
            vec!["-s 10.233.16.0/20 -p tcp -j REDIRECT --to-ports 19004"]
        );
        assert_eq!(table.rules(PARENT_CHAIN), vec![jump()]);
        assert!(diversion.installed(&rule(19004)).await.unwrap());
        assert_eq!(
            table.calls(),
            vec![
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} -N {DIVERSION_CHAIN}"),
                format!("{NAT} {RULE_CHECK} 19004"),
                format!(
                    "{NAT} -A {DIVERSION_CHAIN} -s {RANGE} -p tcp -j REDIRECT --to-ports 19004"
                ),
                format!("{NAT} {JUMP_CHECK}"),
                format!("{NAT} -I {PARENT_CHAIN} 1 {}", jump()),
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} {JUMP_CHECK}"),
                format!("{NAT} {RULE_CHECK} 19004"),
            ]
        );
    }

    #[tokio::test]
    async fn a_rule_in_place_is_left_untouched() {
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        // A rule sandboxd appends to `PREROUTING` comes after the jump.
        table
            .run(words(&[
                "-w",
                "5",
                "-t",
                "nat",
                "-A",
                PARENT_CHAIN,
                "-p",
                "tcp",
                "--dport",
                "8080",
                "-j",
                "DNAT",
            ]))
            .await
            .unwrap();
        table.forget_calls();
        diversion.ensure(&rule(19004)).await.unwrap();
        assert_eq!(
            table.calls(),
            vec![
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} {JUMP_CHECK}"),
                format!("{NAT} {RULE_CHECK} 19004"),
                format!("{NAT} {PARENT_LIST}"),
            ]
        );
        assert_eq!(
            table.rules(PARENT_CHAIN),
            vec![jump(), "-p tcp --dport 8080 -j DNAT".to_owned()]
        );
    }

    /// A rule another party inserted before the jump would decide a
    /// sandbox's connection first: the jump moves back in front of it.
    #[tokio::test]
    async fn a_jump_that_lost_the_first_position_moves_back() {
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        table
            .run(words(&[
                "-w",
                "5",
                "-t",
                "nat",
                "-I",
                PARENT_CHAIN,
                "1",
                "-j",
                "KUBE-SERVICES",
            ]))
            .await
            .unwrap();
        table.forget_calls();
        diversion.ensure(&rule(19004)).await.unwrap();
        assert_eq!(
            table.rules(PARENT_CHAIN),
            vec![jump(), "-j KUBE-SERVICES".to_owned()]
        );
        assert_eq!(
            table.calls(),
            vec![
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} {JUMP_CHECK}"),
                format!("{NAT} {RULE_CHECK} 19004"),
                format!("{NAT} {PARENT_LIST}"),
                format!("{NAT} -D {PARENT_CHAIN} {}", jump()),
                format!("{NAT} -I {PARENT_CHAIN} 1 {}", jump()),
            ]
        );
    }

    /// A start that finds the rule of another port replaces the content of
    /// the chain and adds no second jump.
    #[tokio::test]
    async fn a_stale_rule_is_replaced_without_a_second_jump() {
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        assert!(!diversion.installed(&rule(19005)).await.unwrap());
        table.forget_calls();
        diversion.ensure(&rule(19005)).await.unwrap();
        assert_eq!(
            table.rules(DIVERSION_CHAIN),
            vec!["-s 10.233.16.0/20 -p tcp -j REDIRECT --to-ports 19005"]
        );
        assert_eq!(table.rules(PARENT_CHAIN), vec![jump()]);
        assert_eq!(
            table.calls(),
            vec![
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} {JUMP_CHECK}"),
                format!("{NAT} {RULE_CHECK} 19005"),
                format!("{NAT} -N {DIVERSION_CHAIN}"),
                format!("{NAT} {CHAIN_LIST}"),
                format!("{NAT} {RULE_CHECK} 19005"),
                format!("{NAT} -F {DIVERSION_CHAIN}"),
                format!(
                    "{NAT} -A {DIVERSION_CHAIN} -s {RANGE} -p tcp -j REDIRECT --to-ports 19005"
                ),
                format!("{NAT} {JUMP_CHECK}"),
                format!("{NAT} {PARENT_LIST}"),
            ]
        );
    }

    #[tokio::test]
    async fn a_flushed_table_and_an_emptied_chain_are_restored() {
        // Every rule is gone, as after a flush of the table.
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        table.flush(PARENT_CHAIN);
        assert!(!diversion.installed(&rule(19004)).await.unwrap());
        diversion.ensure(&rule(19004)).await.unwrap();
        assert!(diversion.installed(&rule(19004)).await.unwrap());
        assert_eq!(table.rules(PARENT_CHAIN), vec![jump()]);

        // The chain is gone together with the jump.
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        table.edit(|chains| {
            chains.get_mut(PARENT_CHAIN).map(Vec::clear);
            chains.remove(DIVERSION_CHAIN);
        });
        assert!(!diversion.installed(&rule(19004)).await.unwrap());
        diversion.ensure(&rule(19004)).await.unwrap();
        assert!(diversion.installed(&rule(19004)).await.unwrap());

        // The jump stays while the chain lost its rule.
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        table.flush(DIVERSION_CHAIN);
        assert!(!diversion.installed(&rule(19004)).await.unwrap());
        diversion.ensure(&rule(19004)).await.unwrap();
        assert!(diversion.installed(&rule(19004)).await.unwrap());
        assert_eq!(table.rules(PARENT_CHAIN), vec![jump()]);
    }

    #[tokio::test]
    async fn a_binary_that_cannot_run_or_refuses_fails_the_install() {
        let (diversion, table) = fresh();
        table.fail_next(Failure::MissingBinary, 1);
        let error = diversion.ensure(&rule(19004)).await.unwrap_err();
        assert!(
            matches!(&error, Error::Unavailable(message) if message.contains("could not run")),
            "{error}"
        );
        assert!(table.rules(DIVERSION_CHAIN).is_empty());

        // The chain cannot be created: the failure names the request and
        // what the binary said, whether it refuses or answers "not done".
        for (failure, said) in [
            (Failure::Refused, "not valid"),
            (Failure::NotDone, "Permission denied"),
        ] {
            let (diversion, table) = fresh();
            table.fail_later(1, failure, 1);
            let error = diversion.ensure(&rule(19004)).await.unwrap_err();
            assert!(
                matches!(
                    &error,
                    Error::Unavailable(message) if message.contains("-N") && message.contains(said)
                ),
                "{error}"
            );
        }

        // The parent chain cannot be listed once the rule is in place.
        let (diversion, table) = fresh();
        diversion.ensure(&rule(19004)).await.unwrap();
        table.fail_later(3, Failure::Refused, 1);
        let error = diversion.ensure(&rule(19004)).await.unwrap_err();
        assert!(
            matches!(
                &error,
                Error::Unavailable(message) if message.contains(PARENT_LIST)
            ),
            "{error}"
        );
        // The jump stays where it was.
        assert_eq!(table.rules(PARENT_CHAIN), vec![jump()]);
    }

    #[tokio::test]
    async fn maintenance_puts_the_rule_back_and_keeps_going_when_iptables_is_silent() {
        let (diversion, table) = fresh();
        let health = Arc::new(DiversionHealth::new(3, Duration::from_secs(1)).unwrap());
        let node = NodeDiversion::install(Arc::new(diversion), rule(19004), health)
            .await
            .unwrap();
        assert_eq!(node.rule(), rule(19004));
        assert!(node.health().state().verified);
        let serving = tokio::spawn(async move { node.maintain(Duration::from_millis(20)).await });
        // The table was flushed: the next tick puts the jump back.
        table.flush(PARENT_CHAIN);
        table.forget_calls();
        let restored = async {
            while table.rules(PARENT_CHAIN).is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), restored)
            .await
            .expect("the rule returns on a later tick");
        table.forget_calls();
        // The binary cannot run for three ticks: every tick tries again,
        // and the rule is back once the binary answers.
        table.flush(PARENT_CHAIN);
        table.fail_next(Failure::MissingBinary, 3);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(table.rules(PARENT_CHAIN).is_empty());
        tokio::time::timeout(Duration::from_secs(5), async {
            while table.rules(PARENT_CHAIN).is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("maintenance keeps trying after a failed attempt");
        assert!(
            table
                .calls()
                .iter()
                .all(|call| call.contains("-w 5 -t nat")),
            "every request waits for the table lock"
        );
        assert!(!serving.is_finished());
        serving.abort();
    }

    /// The gate closes only when failing attempts persist past both the
    /// count and the duration, whatever verdict they carry, and the first
    /// confirming attempt reopens it (SE-02).
    #[tokio::test]
    async fn sustained_probe_failure_closes_the_gate_and_a_repair_reopens_it() {
        let (diversion, table) = fresh();
        let health = Arc::new(DiversionHealth::new(3, Duration::from_millis(50)).unwrap());
        let node = NodeDiversion::install(Arc::new(diversion), rule(19004), health.clone())
            .await
            .unwrap();
        let mut health_changes = health.subscribe();
        let serving = tokio::spawn(async move { node.maintain(Duration::from_millis(20)).await });
        // The jump is flushed away and the binary answers nothing for four
        // ticks: the probe cannot tell, the streak grows, and after both
        // the count and the duration are passed the gate is closed.
        table.flush(PARENT_CHAIN);
        table.fail_next(Failure::MissingBinary, 12);
        let closed = async {
            while health_changes.borrow().verified {
                health_changes.changed().await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .expect("the health gate closes on sustained probe failure");
        let closed_state = health.state();
        assert_eq!(closed_state.verdict, Some(DiversionVerdict::Unknown));
        assert!(closed_state.consecutive_failures >= 3);
        assert!(closed_state.failing_since_unix_ms.is_some());
        // The binary answers again: the rule returns, the gate reopens.
        let reopened = async {
            while !health_changes.borrow().verified {
                health_changes.changed().await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(5), reopened)
            .await
            .expect("the health gate reopens with the rule back");
        assert_eq!(health.state().verdict, Some(DiversionVerdict::InPlace));
        assert_eq!(health.state().consecutive_failures, 0);
        serving.abort();
    }

    /// The verdict keeps a rule the probe confirmed absent apart from a
    /// probe that could not answer: the answer stays distinct (SE-02
    /// anti-false-positive), and the gate closes on it once both
    /// conditions are passed.
    #[tokio::test]
    async fn a_confirmed_absent_rule_is_missing_not_unknown() {
        let (diversion, table) = fresh();
        let health = Arc::new(DiversionHealth::new(1, Duration::from_millis(1)).unwrap());
        let node = NodeDiversion::install(Arc::new(diversion), rule(19004), health.clone())
            .await
            .unwrap();
        // The jump is gone; the insert that would put it back is refused,
        // so the probe after the failed repair answers "not in place".
        table.flush(PARENT_CHAIN);
        table.fail_later(6, Failure::Refused, 1);
        let (repaired, verdict) = node.attempt().await;
        assert!(repaired.is_err());
        assert_eq!(verdict, DiversionVerdict::Missing);
        // The first failing attempt alone does not close the gate: the
        // duration condition is not passed yet.
        let state = health.observe(verdict);
        assert_eq!(state.verdict, Some(DiversionVerdict::Missing));
        assert!(state.verified);
        tokio::time::sleep(Duration::from_millis(2)).await;
        let closed = health.observe(DiversionVerdict::Missing);
        assert!(
            !closed.verified,
            "the gate closes on a confirmed absent rule"
        );
    }

    #[test]
    fn a_health_gate_needs_positive_thresholds_and_durations() {
        assert!(DiversionHealth::new(0, Duration::from_secs(1)).is_err());
        assert!(DiversionHealth::new(1, Duration::ZERO).is_err());
        let health = DiversionHealth::new(3, Duration::from_secs(10)).unwrap();
        let state = health.state();
        assert_eq!(state.verdict, None);
        assert!(state.verified);
        assert_eq!(state.consecutive_failures, 0);
    }

    /// Runs the real binary inside a private network namespace, which
    /// needs root and `unshare`; `ADX_EGRESS_DIVERSION_TEST_IPTABLES` names
    /// the binary. The test re-runs its own test binary under `unshare -n`.
    #[tokio::test]
    #[ignore = "needs root, unshare and an iptables binary"]
    async fn the_real_binary_installs_replaces_and_restores_the_rule() {
        const NAMESPACE: &str = "ADX_EGRESS_DIVERSION_TEST_NETNS";
        const TEST: &str =
            "egress_diversion::tests::the_real_binary_installs_replaces_and_restores_the_rule";
        let program = std::env::var("ADX_EGRESS_DIVERSION_TEST_IPTABLES")
            .unwrap_or_else(|_| "iptables".to_owned());
        if std::env::var_os(NAMESPACE).is_none() {
            let status = std::process::Command::new("unshare")
                .args(["-n"])
                .arg(std::env::current_exe().expect("the test binary has a path"))
                .args(["--exact", TEST, "--ignored", "--nocapture"])
                .env(NAMESPACE, "1")
                .status()
                .expect("the test binary can re-run itself in a network namespace");
            assert!(status.success(), "the test failed inside its namespace");
            return;
        }

        /// One direct invocation, answering its success and its listing.
        async fn iptables(program: &str, args: &[&str]) -> (bool, String) {
            let output = tokio::process::Command::new(program)
                .args(args)
                .output()
                .await
                .expect("the binary runs");
            (
                output.status.success(),
                String::from_utf8_lossy(&output.stdout).into_owned(),
            )
        }
        async fn listing(program: &str, chain: &str) -> String {
            let (listed, stdout) = iptables(program, &["-w", "5", "-t", "nat", "-S", chain]).await;
            assert!(listed, "{stdout}");
            stdout
        }

        let diversion = IptablesDiversion::with_program(&program);
        assert!(!diversion.installed(&rule(19004)).await.unwrap());
        diversion.ensure(&rule(19004)).await.unwrap();
        assert!(diversion.installed(&rule(19004)).await.unwrap());
        let parent = listing(&program, PARENT_CHAIN).await;
        assert!(
            parent.contains(&format!("-A {PARENT_CHAIN} -j {DIVERSION_CHAIN}")),
            "{parent}"
        );
        let chain = listing(&program, DIVERSION_CHAIN).await;
        assert!(
            chain.contains(&format!(
                "-A {DIVERSION_CHAIN} -s {RANGE} -p tcp -j REDIRECT --to-ports 19004"
            )),
            "{chain}"
        );
        // A second start changes nothing.
        diversion.ensure(&rule(19004)).await.unwrap();
        assert_eq!(listing(&program, PARENT_CHAIN).await, parent);
        assert_eq!(listing(&program, DIVERSION_CHAIN).await, chain);
        // A rule inserted before the jump moves behind it.
        assert!(
            iptables(
                &program,
                &["-w", "5", "-t", "nat", "-N", "ADX-EGRESS-TEST-OTHER"]
            )
            .await
            .0
        );
        assert!(
            iptables(
                &program,
                &[
                    "-w",
                    "5",
                    "-t",
                    "nat",
                    "-I",
                    PARENT_CHAIN,
                    "1",
                    "-j",
                    "ADX-EGRESS-TEST-OTHER",
                ]
            )
            .await
            .0
        );
        /// The first rule of the listing, comments aside.
        fn first_rule(listing: &str) -> &str {
            listing
                .lines()
                .find_map(|line| line.strip_prefix("-A "))
                .unwrap_or("")
        }
        let displaced = listing(&program, PARENT_CHAIN).await;
        assert!(
            first_rule(&displaced).contains("ADX-EGRESS-TEST-OTHER"),
            "{displaced}"
        );
        diversion.ensure(&rule(19004)).await.unwrap();
        let restored = listing(&program, PARENT_CHAIN).await;
        assert!(
            first_rule(&restored) == format!("{PARENT_CHAIN} -j {DIVERSION_CHAIN}"),
            "{restored}"
        );
        assert_eq!(
            restored,
            format!("{parent}-A {PARENT_CHAIN} -j ADX-EGRESS-TEST-OTHER\n")
        );
        // Another port replaces the rule and keeps one jump.
        diversion.ensure(&rule(19005)).await.unwrap();
        assert!(!diversion.installed(&rule(19004)).await.unwrap());
        assert!(diversion.installed(&rule(19005)).await.unwrap());
        let replaced = listing(&program, DIVERSION_CHAIN).await;
        assert!(replaced.contains("--to-ports 19005"), "{replaced}");
        assert!(!replaced.contains("--to-ports 19004"), "{replaced}");
        assert_eq!(listing(&program, PARENT_CHAIN).await, restored);
        // A flushed table gets the rule back, the jump in front again.
        assert!(iptables(&program, &["-w", "5", "-t", "nat", "-F"]).await.0);
        assert!(!diversion.installed(&rule(19005)).await.unwrap());
        assert!(
            iptables(
                &program,
                &[
                    "-w",
                    "5",
                    "-t",
                    "nat",
                    "-A",
                    PARENT_CHAIN,
                    "-j",
                    "ADX-EGRESS-TEST-OTHER"
                ]
            )
            .await
            .0
        );
        diversion.ensure(&rule(19005)).await.unwrap();
        assert!(diversion.installed(&rule(19005)).await.unwrap());
        assert_eq!(listing(&program, PARENT_CHAIN).await, restored);
    }
}
