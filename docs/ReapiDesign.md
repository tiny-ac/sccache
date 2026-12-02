# REAPI High Level Design

Add an optional REAPI (Remote Execution API v2) backend to sccache. Teams that already run a REAPI farm can compile Rust on it, moving work off small CI runners and sharing results across machines and checkouts through the farm's Action Cache. Crates that depend on a proc macro, or on another crate that holds a local path, share results only with builds at the same paths (see [Crates that hold a local path](#crates-that-hold-a-local-path)). Without REAPI configuration, sccache behaves as it does today. If a compile is unsupported or the farm cannot be used, sccache compiles locally.

Turning REAPI on also changes how sccache runs most local rustc compiles and some C/C++ compiles, so their entries in sccache's own cache start cold (see [Side effects](#side-effects)).

Terms:
- **Action:** one compile, described by the digests of its command and inputs.
- **Mapping:** turning a compile into an action, with paths relative to the worker's directory.
- **Action Cache:** maps an action's digest to its result.
- **CAS** (content-addressable storage): holds inputs and outputs by digest.
- **Farm:** a REAPI server, such as Buildbarn or NativeLink, and its **workers**.

Relevant links:
- Tracking issue: [mozilla/sccache#358](https://github.com/mozilla/sccache/issues/358)
- Protocol definitions: [bazelbuild/remote-apis](https://github.com/bazelbuild/remote-apis)
- Rust bindings: [bazel-remote-apis](https://crates.io/crates/bazel-remote-apis)
- Issue in cargo: [rust-lang/cargo#7468](https://github.com/rust-lang/cargo/issues/7468), REAPI support in Cargo itself
- Implementation: [wyeworks/sccache at `c60dd7c6`](https://github.com/wyeworks/sccache/tree/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96), the version this doc describes. The doc evolves with that branch. Where they differ, the doc describes the intended behavior.

## Why REAPI alongside sccache-dist

sccache-dist suits a team with spare machines and no build infrastructure: its scheduler and build servers come with sccache. REAPI suits teams that already run a farm for Bazel or other tools. sccache can use that farm without a second cluster, and its Action Cache shares results across machines and checkout paths, within the limits in [Considerations](#considerations). A REAPI farm needs a CAS, which is more than a small office may want to run, as [a comment on #358](https://github.com/mozilla/sccache/issues/358#issuecomment-469032196) points out, so sccache-dist stays for that case. REAPI adds a backend, and sccache-dist keeps working as it does today.

## Scope

- Rust rlib crates compiled on REAPI backends that support v2.1 or a later v2 version, SHA-256 digests and an Action Cache, tested against Buildbarn and NativeLink.
- Linux farms, with Linux and macOS clients. How much of a build can run remotely depends on the client platform (see [Compiles that stay local](#compiles-that-stay-local)).
- C/C++ compiles from Cargo build scripts, such as those using the `cc` crate, with GCC or Clang on a Linux client.
- Fallback to local compiles when the farm is unavailable.
- Credentials: TLS with a custom CA, mTLS, a bearer token, static headers and [Bazel credential helpers](https://github.com/EngFlow/credential-helper-spec).

We know [Architecture.md](Architecture.md) expects client-side mode to become the only supported mode. We propose starting with server-side mode anyway: client-side mode still detects the compiler and rehashes the sysroot on every compile, and remote compiles there need IPC changes first (see [Client-side vs server-side mode](#client-side-vs-server-side-mode)). We'd like maintainer feedback on that order and on the [executor interface](#proposed-executor-interface).

## What it adds to sccache

- A `reapi` cargo feature, off by default. With `dist-client` also built, configuring both `[reapi]` and `dist.scheduler_url` is an error.
- Dependencies under that feature, new in Cargo.lock:
    - `bazel-remote-apis`: the REAPI message types and gRPC clients
    - `tonic`: gRPC
    - `tonic-prost`: tonic's protobuf codec, pulled in by `bazel-remote-apis`
    - `hyper-timeout`: timeouts on gRPC connections, pulled in by `tonic`
- Dependencies under that feature, already in Cargo.lock:
    - `prost`: protobuf encoding
    - `rustls`: TLS
    - `sha2`: SHA-256 digests, already optional in sccache
    - `flate2`: unpacking the Linux toolchain archive for macOS clients, already optional in sccache
- New in Cargo.lock for the tests' fake server only: `axum`, `axum-core` and `matchit`
- Tests in CI:
    - unit tests with and without default features
    - a Windows build check
    - integration tests against NativeLink and Buildbarn

## Architecture and flow

Today, sccache checks its configured storage before deciding where to compile.
On a cache miss, it compiles locally or uses sccache-dist when available. REAPI keeps that order: sccache's own storage is checked first, and a result from the farm is stored there like a local compile's, so later builds find it without contacting the farm.

### Current flow

```mermaid
flowchart TD
    Invocation(["Compiler invocation from Cargo"]) --> Supported{"Supported?"}
    Supported -->|no| Uncached["Compile locally without caching"]
    Supported -->|yes| Key["Discover inputs and compute the sccache key"]
    Key --> Storage[("sccache storage")]
    Storage -->|hit| Restore["Restore outputs"]
    Storage -->|miss| Distributable{"sccache-dist usable and<br/>the compile distributable?"}
    Distributable -->|no| Local["Compile locally"]
    Distributable -->|yes| Dist{"Run on sccache-dist"}
    Dist -->|success| Retrieve["Retrieve outputs"]
    Dist -->|"compile error, or fatal<br/>client or configuration error"| ReturnError["Return an error"]
    Dist -->|recoverable infrastructure failure| Local
    Local --> Store["Store a successful cacheable result"]
    Retrieve --> Store
    Store --> Done(["Return to Cargo"])
    Restore --> Done
    Uncached --> Done
    ReturnError --> Done

    classDef input fill:#4fc3f7,stroke:#01579b,color:#000
    classDef decision fill:#e0e0e0,stroke:#424242,color:#000
    classDef store fill:#ffb74d,stroke:#e65100,color:#000
    classDef action fill:#81c784,stroke:#1b5e20,color:#000
    class Invocation,Done input
    class Supported,Distributable,Dist decision
    class Storage store
    class Uncached,Key,Restore,Local,Retrieve,Store,ReturnError action
```

### Proposed executor interface

This design adds a common executor interface at the current local/remote decision. The existing sccache-dist path is adapted to it, and REAPI is added as a separate backend.

```mermaid
flowchart LR
    Miss(["Cache miss"]) --> Executor{"Configured compile executor"}
    Executor --> Local["Local"]
    Executor --> Dist["sccache-dist"]
    Executor --> Reapi["REAPI"]

    classDef input fill:#4fc3f7,stroke:#01579b,color:#000
    classDef decision fill:#e0e0e0,stroke:#424242,color:#000
    classDef store fill:#ffb74d,stroke:#e65100,color:#000
    classDef action fill:#81c784,stroke:#1b5e20,color:#000
    class Miss input
    class Executor decision
    class Local,Dist,Reapi action
```

The interface:

```rust
#[async_trait]
pub trait CompileExecutor<T: CommandCreatorSync>: Send + Sync {
    fn hash_key_options(&self) -> HashKeyOptions {
        HashKeyOptions::default()
    }

    /// Runs after input discovery, before the final cache key and lookup.
    async fn prepare(&self, compilation: Box<dyn Compilation<T>>) -> Result<PreparedCompile<T>> {
        Ok(PreparedCompile {
            compilation,
            local_compile_changes: LocalCompileChanges::default(),
        })
    }

    /// Runs one compile and leaves successful outputs at their local paths.
    async fn execute(&self, request: CompileRequest<'_, T>) -> Result<CompileOutcome>;
}
```

It has three implementations (local, sccache-dist and REAPI), and sccache picks one from its configuration.

Methods:
- `hash_key_options` is read when sccache computes the cache key. sccache-dist uses it to say whether the compile may be distributed and whether to preprocess with only includes rewritten, which changes the key.
- `prepare` runs once sccache has computed the key from the inputs. It lets REAPI adjust compiles that run locally, for example remapping paths, so their outputs match a worker's. Those changes are added to the key, so a compile with REAPI's changes and the same compile without them get separate entries.
- `execute` runs the compile on a cache miss.

Code changes:
- Moving sccache-dist onto the interface changes [`src/compiler/compiler.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/compiler/compiler.rs), [`src/compiler/mod.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/compiler/mod.rs) and [`src/server.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/server.rs), and adds [`src/compiler/remote/`](https://github.com/wyeworks/sccache/tree/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/compiler/remote), which holds the interface and the local executor ([`mod.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/compiler/remote/mod.rs)) and the sccache-dist executor ([`dist.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/compiler/remote/dist.rs)).
- The only change in `src/dist` moves two helpers REAPI reuses out of [`src/dist/pkg.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/dist/pkg.rs): listing a compiler's shared libraries ([`ldd.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/dist/ldd.rs)) and simplifying paths ([`simplify_path.rs`](https://github.com/wyeworks/sccache/blob/c60dd7c6d3e73753ef3df7d75d1e2848eb261c96/src/dist/simplify_path.rs)).

### REAPI flow

When REAPI is configured, a cache miss enters this backend. Ineligible actions and remote failures fall back locally.

```mermaid
flowchart TD
    Miss(["Cache miss"]) --> Eligible{"Eligible for REAPI?"}
    Eligible -->|"no, or lookups paused"| Local["Compile locally"]
    Eligible -->|yes| ActionCache[("REAPI Action Cache")]
    ActionCache -->|lookup failed| Local
    ActionCache -->|successful hit| FetchHit["Fetch the hit's outputs"]
    ActionCache -->|miss or cached failed result| Where{"Where to compile?"}
    FetchHit -->|outputs missing from CAS| Where
    FetchHit -->|other fetch failure| Local
    FetchHit -->|fetched| Store
    Where -->|"on_miss = local,<br/>free local slot,<br/>queue timeout,<br/>execution pause,<br/>failed worker check,<br/>or another reason"| Local
    Where -->|remote execution| Upload["Upload missing inputs<br/>and toolchain to CAS"]
    Upload -->|upload failed| Local
    Upload --> Execute{"Execute on a worker"}
    Execute -->|success| Fetch["Fetch the worker's outputs"]
    Execute -->|"compile error,<br/>RPC failure,<br/>deadline,<br/>worker failure,<br/>or farm queue timeout"| Local
    Fetch -->|fetch failure| Local
    Fetch -->|fetched| Store["Store a successful result<br/>in sccache storage"]
    Local --> Store
    Store --> Done(["Return to Cargo"])

    classDef input fill:#4fc3f7,stroke:#01579b,color:#000
    classDef decision fill:#e0e0e0,stroke:#424242,color:#000
    classDef store fill:#ffb74d,stroke:#e65100,color:#000
    classDef action fill:#81c784,stroke:#1b5e20,color:#000
    class Miss,Done input
    class Eligible,Where,Execute decision
    class ActionCache store
    class Local,FetchHit,Upload,Fetch,Store action
```

A compile that fails on a worker runs again locally:
- This protects against failures only the worker has, such as a file or directory sccache left out of the action. sccache-dist instead returns the worker's error, and its users have hit such failures ([#3031](https://github.com/mozilla/sccache/issues/3031)).
- sccache doesn't reuse a failed result, so a crate with a compile error compiles on a worker and then locally, on every build.
- When a [local slot](#scheduling-on-a-cache-miss) is free, a Rust crate compiles only locally, so the error costs one compile.

Treated as a miss:
- An Action Cache entry for a compile that failed, with a non-zero exit code, since the failure may have come from a transient worker problem.
- A hit whose outputs are no longer in the CAS.

Where results are stored:
- A local fallback's result goes into sccache's configured storage, like any other successful local compile.
- Only executions on the farm fill the REAPI Action Cache. Clients don't write to it.

### Scheduling on a cache miss

sccache can use the client machine for part of the work (see [#617](https://github.com/mozilla/sccache/issues/617)):

- `local_slots` caps how many compiles run locally at once. While a local slot is free, a miss compiles locally.
- `remote_slots` caps how many executions run on the farm at once.
- A miss that finds no free slot waits for the first local or remote slot to free up, and compiles locally after `queue_timeout_secs`.
- Without `local_slots`, misses go to the farm, within `remote_slots`. Without `remote_slots`, executions aren't limited.

An execution that the farm keeps queued for longer than `queue_timeout_secs` also compiles locally. sccache stops waiting without cancelling it, so whether the farm still runs it and caches the result depends on the server.

A miss that compiles locally doesn't reach the farm's Action Cache, so other clients don't get a hit for it. A Cargo build runs at most `-j` compiles at once, so with `local_slots` at `-j` or more, its misses find a free local slot and compile locally. Set `local_slots` below `-j` to send the rest to the farm.

With `on_miss = "local"`, sccache looks up results but doesn't execute on the farm. For example, a developer machine can reuse what CI or other developers executed on the farm, without adding work to it. A hit needs the same `instance_name`, `salt`, toolchain, inputs, arguments, tracked environment variables and platform properties as the action that was executed. Crates above a crate that holds a local path, such as a proc macro, also need that path to match (see [Crates that hold a local path](#crates-that-hold-a-local-path)).

## Example configuration

Example settings. Names and defaults may still change.

```toml
[reapi]
endpoint = "grpcs://<your-farm>:443"
instance_name = "<if required by the service>"
auth_token_file = "<path to configured credentials>"
# On an action cache miss: run it on the farm, or compile here.
on_miss = "execute"           # execute | local - defaults to execute
local_slots = 4               # optional
remote_slots = 32             # optional
queue_timeout_secs = 60       # optional, 60 by default
salt = "<optional>"           # a new salt starts a new set of Action Cache entries, for example after changing the worker environment

[reapi.platform]
OSFamily = "linux"
```

## Compiles that stay local

- **Work sccache doesn't cache:** Linking, binary targets, proc-macro crate builds, and build-script execution stay local, since sccache does not cache them.
- **Staticlibs** stay local. A staticlib bundles the object code of every dependency and of std, which the action's inputs don't hold.
- **Compiles the worker can't reproduce:** Windows clients, rustc drivers such as clippy-driver, a rustc without a commit hash (the [worker check](#data-and-failure-handling) compares commit hashes), `-C target-cpu=native`, PGO profiles, custom target specs, and a user's `--remap-path-prefix`.
- **Cache bypass:** builds with `SCCACHE_RECACHE` or `SCCACHE_NO_CACHE` set compile locally, and skip the REAPI Action Cache lookup too.
- **Incrementally compiled crates** aren't cached by sccache by default (see the [README](../README.md#rust)). With `SCCACHE_ALLOW_INCREMENTAL=cache`, sccache caches them, but they still compile locally, as they do with sccache-dist: the incremental directory is local state.
- **Unsupported C/C++ compiles:** standalone assembly, archiving, linking, compiles of more than one source file, Clang config files, `-march=native`, precompiled headers, coverage, and options that read extra files or write outputs other than an object and a depfile stay local. So do C/C++ compiles on macOS clients.
- **Proc macros on clients that don't run Linux:** a proc macro is a library for the client's OS. On clients that don't run Linux, a compile that loads one stays local. A Linux client's proc macros load on its workers, which share its OS and CPU architecture.
- **Files outside the cwd and target dir:** sccache needs the full compile inputs and path-independent outputs. A compile whose inputs or outputs fall outside the cwd and Cargo's target dir stays local.

## Data and failure handling

**What sccache sends for each compile**
- Rust: the toolchain, source and dependency files, and the environment variables the compile tracks.
- C/C++: the source preprocessed on the client, the compiler, its helper programs and their shared libraries.

**Toolchains and workers**
- Linux clients upload their own rustc and sysroot to the CAS once. The compiler is part of the action's key.
- macOS clients require a pre-configured Linux toolchain archive, set as a `[[dist.toolchains]]` entry with `type = "path_override"` as for sccache-dist (see [DistributedQuickstart.md](DistributedQuickstart.md)). REAPI reads that entry without a scheduler. sccache keeps a compile local when the archive's std differs from the local one, which is the mismatch [#849](https://github.com/mozilla/sccache/issues/849) asks sccache-dist to detect.
- Workers need the CPU architecture of the uploaded toolchain and a minimal image: `/bin/sh` and a glibc at least as new as the one the uploaded rustc needs. For C/C++, the glibc must be at least as new as the client's, since the compiler and its libraries come from the client and glibc from the worker.
- With workers of more than one architecture, a `[reapi.platform]` property such as `Arch` keeps actions on the right ones.

**Worker check**
- Rust: before the first remote compile with a toolchain, sccache runs `rustc -vV` on a worker. The check fails if rustc doesn't run there, or if its commit hash differs from the local rustc's.
- C/C++: before the first remote compile with a compiler, sccache asks the uploaded compiler on a worker for its target, its version and the helper programs it uses (such as `cc1` and `as`), and has it compile a one-line source. It asks the local compiler the same. The check fails if any step fails, locally or on the worker, or if the answers differ.
- After a failed check, that toolchain's misses compile locally until the sccache server stops. Lookups with that toolchain go on, since a hit comes from an action a worker already ran with that toolchain.
- If the check can't run, for example after an RPC error, the next miss sent to a worker runs it again. Repeated upload or execution failures pause executions (see Failures below), and the check isn't retried during the pause.

**Failures**
- Each RPC has a deadline, and a call that a busy or restarting server refuses is retried. If it still fails, sccache compiles locally and reports the reason.
- Repeated lookup failures pause lookups for a while, and repeated upload or execution failures pause executions. The pause grows longer while the farm keeps failing.
- A farm with no matching worker counts as an execution failure, since a pool that scales from zero may start a worker soon.

**Credentials**
- Credentials come from trusted user configuration. The REAPI service enforces permissions for its CAS, Action Cache, and Execution services.
- A farm that refuses the credentials isn't used until they change or sccache restarts. If it refuses only uploads or executions, lookups go on.
- sccache-dist fails the compile when the scheduler rejects its credentials. REAPI compiles locally instead, so an expired CI token doesn't break builds. `sccache --show-stats` shows the reason, and `SCCACHE_LOG=warn` logs it.

**What the farm sees**
- Everything sccache sends: sources, arguments, and the values of the environment variables a compile reads, secrets included. Keeping that data from the farm's operators is a non-goal.
- Every request carries a `RequestMetadata` naming sccache, its version and the server run, and requests for an action also name the action, so farm operators can tell sccache's runs and actions apart.

**Trust**
- Anyone who can execute on a farm instance can influence what its workers write to the Action Cache, because the client chooses the toolchain, inputs and command. So everyone with access to an instance is assumed to be trusted. Use `grpcs://`, and a farm whose Action Cache only its workers can write.
- Builds you don't trust, such as CI for pull requests from forks, need credentials that can only read the Action Cache, or an instance of their own. `on_miss = "local"` is client configuration and doesn't limit what a token can do.
- Workers run code the client sends (rustc, proc macros, C compilers), so the farm should run each action in its own sandbox, without network access or cloud credentials.
- A proc macro that reads env vars or files that rustc doesn't record in the dep-info gets the worker's values, and they aren't part of the action's key. Keeping worker images minimal limits what such a proc macro can find there.

**Checks on results**
- sccache verifies inline outputs against their digests, accepts only the outputs it declared, and refuses output symlinks.
- It caps the size of the compiler's output, of output files and of the farm's responses. Larger results compile locally.
- It removes terminal control sequences other than colors from the compiler's output.
- A bad result that reached sccache's own storage stays there when `salt` changes, since `salt` is part of the action's key and not of sccache's. Removing it means clearing that storage.

## Client-side vs server-side mode

sccache supports two execution modes. The execution mode determines which process runs the compiler and talks to the storage backend.

Server-side mode is sccache's current default, with the daemon running the compilation. Client-side mode runs the compile in the CLI and uses the daemon for shared services. [Architecture.md](Architecture.md) expects it to become the only supported mode.

The REAPI backend and executor interface can be the same in either mode. In server-side mode, the daemon calls the executor directly, as it calls sccache-dist today. In client-side mode, the request crosses IPC to the daemon, which owns the shared connection and state.

Client-side mode has two open sccache issues:
- The IPC frame limit can drop large cache entries unless `SCCACHE_MAX_FRAME_LENGTH` is raised (see [#2796](https://github.com/mozilla/sccache/issues/2796), [relevant code](https://github.com/mozilla/sccache/blob/7bdb9bdcde435fd365e291715a6003f3ca28c2f9/src/server.rs#L1090)).
- Each compile detects the compiler again and rehashes the sysroot's libraries (see [`commands.rs`](https://github.com/mozilla/sccache/blob/7bdb9bdcde435fd365e291715a6003f3ca28c2f9/src/commands.rs#L734), [`rust.rs`](https://github.com/mozilla/sccache/blob/7bdb9bdcde435fd365e291715a6003f3ca28c2f9/src/compiler/rust.rs#L734)).

Server-side mode detects the compiler and hashes the sysroot once and keeps the results in memory. Since [#2942](https://github.com/mozilla/sccache/pull/2942), it also keeps each crate's dep-info and output lists, so later compiles of the crate reuse them.

Client-side mode doesn't support remote compiles today, sccache-dist included. The executor interface is how we'd fix that, and it is useful upstream even without REAPI:

- sccache-dist could then run in client-side mode, which removes one obstacle to dropping server-side mode.
- It is the place to decide, for any remote backend, when the client machine should compile locally instead (see [Scheduling on a cache miss](#scheduling-on-a-cache-miss)).

The implementation starts with server-side mode, which needs fewer changes. Enabling REAPI turns off client-side mode for now.

Client-side support is the next step. Each CLI maps its own compile and sends it to the daemon, which looks it up or executes it with its single connection to the farm. The slots and the pauses then cover every CLI. If the daemon can't answer, the CLI compiles locally.

Open question for maintainers: would you rather have client-side mode first? It would let sccache-dist run in client-side mode sooner. The cost is that no REAPI compile works until the IPC changes and the daemon's shared connection land, and the client-side issues above affect the first benchmarks.

## Considerations

### Paths and cache sharing

Actions use paths relative to the worker's directory, plus `--remap-path-prefix`, so most outputs are the same from any checkout.

#### Local compiles change too

When REAPI is configured, sccache changes every rustc compile whose paths it can map, local ones included, so that local and remote compiles produce the same bytes. It adds:
- path remapping
- a sysroot of symlinks without rust-src, so that std's source paths stay under `/rustc/<commit>` as on a worker

These compiles get no changes:
- compiles on Windows clients
- rustc drivers such as clippy-driver
- compiles with the user's own `--remap-path-prefix`
- proc-macro compiles, which sccache doesn't cache

On Linux clients, C/C++ compiles that could run remotely run locally the way a worker runs them, from the preprocessed source.

Local fallback compiles use the same remapping, so crates that depend on them get hits when rustc's output is deterministic (see [rustc non-determinism](#rustc-non-determinism)) and no crate below them holds a local path (see [Crates that hold a local path](#crates-that-hold-a-local-path)).

#### Side effects

- These changes are part of sccache's cache key, so sccache's own cache keeps builds with and without REAPI apart, and turning REAPI on starts that cache cold for the compiles that get them.
- Panic messages and debug info contain relative paths.

#### Crates that hold a local path

A crate whose output holds a local path changes the inputs of every crate above it, directly or through other crates, since its compiled output is one of their inputs. Two known kinds of crates hold a local path:
- Proc macros such as `serde_derive`, which sccache doesn't cache, hold the path of their sources.
- A crate whose output contains the worker's root, such as one using `env!("CARGO_MANIFEST_DIR")`, compiles locally, since its worker result is refused, both the first time and on later Action Cache hits. Its output then holds the path of its sources, or the target dir for a crate that keeps `env!("OUT_DIR")` as a value.

The path it holds decides where crates above it miss:
- A workspace crate usually holds its checkout path, so crates above it miss in other checkouts.
- A registry or git crate usually holds the cargo home path, so crates above it miss on machines with another cargo home. The default cargo home is `~/.cargo`, which differs between users whose home directories differ.
- A crate that keeps `env!("OUT_DIR")` holds the target dir, so crates above it miss with another target dir.

The same cargo home path on every machine, such as `/opt/cargo`, avoids the second. Machines with the same cargo home, checkout and target dir paths, such as CI runners started from one image, avoid all three. Whether a different rustup home also matters hasn't been tested.

### rustc non-determinism

rustc's metadata can be non-deterministic, so a worker's output for a crate can differ from a local compile's. Crates affected by it still compile remotely.

sccache's key and the action's digest both hash the crates a crate depends on. So when a dependency's output differs between a worker and the client, its dependents miss in sccache's cache and in the Action Cache.

Recent versions fix the known cases:
- [rust#159718](https://github.com/rust-lang/rust/pull/159718): doc-link order, which also made `.rmeta` depend on unrelated files in the library search path ([rust#159677](https://github.com/rust-lang/rust/issues/159677)), fixed in 1.99
- [rust#161450](https://github.com/rust-lang/rust/pull/161450): syntax-context encoding, which differed between host CPUs, fixed in 1.100
- [rust#164379](https://github.com/rust-lang/rust/issues/164379): the `impl Trait` associated-type map, which also differs between host CPUs, expected to be fixed by [rust#164507](https://github.com/rust-lang/rust/pull/164507) in 1.101

### Performance

#### When it pays off

- Benchmarking is ongoing work: we have compared, and keep comparing, plain cargo, local sccache and REAPI on projects of varying sizes and structure, cold and warm, with repeated runs and the farm's hardware stated.
- Remote execution likely pays off on small CI runners and when results are shared. On a fast local machine with mostly idle CPUs, small compiles might not save time (see [Scheduling on a cache miss](#scheduling-on-a-cache-miss)).
- In dev builds, Cargo compiles workspace members and path dependencies incrementally by default, so they stay local and only the other dependencies reach the farm. Release builds, and builds with `CARGO_INCREMENTAL=0`, send them too.

#### Limits

- Cargo's `-j` caps how many compiles run at once, remote ones included. A higher `-j` uses more of the farm, but also runs more local-only work at once, such as linking and proc-macro builds, which `local_slots` doesn't limit.
- sccache has no build graph, so every hit and every execution downloads all of its outputs. There is no equivalent of Bazel's "build without the bytes".
- A build script can archive C/C++ objects with a tool that records timestamps. The crate that bundles that archive then gets new inputs whenever the build script runs again, and misses in the Action Cache.
- sccache sends `.rmeta` notifications for local rustc compiles since [#2875](https://github.com/mozilla/sccache/pull/2875). A remote compile returns its `.rmeta` only when it finishes, so Cargo can't start dependent crates early. Sending metadata early is a follow-up (see [Follow-ups](#follow-ups-and-potential-future-work)).

### Server differences

REAPI servers differ in their limits and in what they support. sccache reads the server's capabilities when it connects:
- It splits uploads to fit the server's batch limit, and sends larger files through ByteStream.
- A server without REAPI v2.1 or a later v2 version, SHA-256 digests or an Action Cache isn't used, and compiles stay local.

Servers can also report the same problem with different error codes. sccache compiles locally on an error it doesn't recognize.


## General acceptance checks

- On a rustc with the determinism fixes listed in [rustc non-determinism](#rustc-non-determinism), compare local and remote outputs byte for byte for supported client/worker combinations.
- Verify that a second checkout on the same machine, at a different path, gets Action Cache hits for crates with none of these below them: a workspace proc macro, a workspace crate using `env!("CARGO_MANIFEST_DIR")`, or a crate that keeps `env!("OUT_DIR")` as a value.
- Make the farm unavailable or let an RPC deadline expire: confirm the build completes locally and reports the fallback.
- Without REAPI configured, confirm sccache behaves as before.
- With sccache-dist on the executor interface, confirm its existing tests pass and a distributed build behaves as before.
- Compare repeated cold and warm builds with local Cargo, including cache hits, remote execution, and fallback overhead.
- With `on_miss = "local"`, confirm the build doesn't execute on the farm or write to it.

## Follow-ups and potential future work

- Remap paths in proc-macro compiles, so that the crates above a proc macro share results across checkouts and cargo homes. A spike on Linux found a workspace proc macro's library identical across checkouts with the `--remap-path-prefix` arguments REAPI already adds to other local compiles.
- Add local-first placement to sccache-dist through the executor interface ([#617](https://github.com/mozilla/sccache/issues/617)), so its clients also compile on the client machine when a local slot is free.
- Split compiling from linking: stabilize rustc's `-Z no-link` / `-Z link-only`, so binaries can be cached and compiled remotely too.
- Support macOS clients fully, including crates that use proc macros, which wasm proc macros may unblock ([MCP #1017](https://github.com/rust-lang/compiler-team/issues/1017), [tracking issue](https://github.com/rust-lang/rust/issues/160389)).
- Run C/C++ compiles from macOS clients remotely.
- Build the Linux toolchain archive for macOS clients automatically.
- Feed cargo's cross-workspace cache from a REAPI cache.
- Publish a standalone REAPI client crate, if other tools want one.
- Use a REAPI cache without execution, such as bazel-remote. Clients would then need to write their local results into it. [#2278](https://github.com/mozilla/sccache/issues/2278) shows demand for bazel-remote, which users try today through the WebDAV backend.
- Validate execution on workers of another CPU architecture, for clients with a Linux toolchain archive, on Rust 1.101+, which is expected to fix CPU-dependent metadata ([rust#164507](https://github.com/rust-lang/rust/pull/164507)).
- Rely on Cargo's `profile.trim-paths` (to be stable in 1.101, [cargo#17488](https://github.com/rust-lang/cargo/pull/17488)) when a build enables it, instead of adding sccache's own remapping, so builds with and without REAPI share sccache's cache.
- Make sccache's Rust keys path-independent ([#2652](https://github.com/mozilla/sccache/issues/2652)), so its own cache also hits across checkouts.
- Avoid compiling a failing crate twice, while keeping the local rerun. goma did much of this. Bazel and, by default, Buck2 return the remote error instead.
    - Compare the worker's and the local result, and count and warn about failures only the worker has.
    - Remember for the session which crates failed on a worker, and compile them locally first until they compile again.
    - Pause executions after repeated failures only the worker has.
- Return a remote compile's `.rmeta` before its `.rlib`, so Cargo pipelining keeps working ([#2496](https://github.com/mozilla/sccache/issues/2496) proposes the same for cache hits).
