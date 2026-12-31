use clap::Parser;
use cutex::agent_bus::identity::{merge_agent_groups, normalize_agent_groups};
use cutex::cli::args::{Cli, CommandKind, SessionListArgs, SessionListSort};

use super::{
    agent, auth, launch, launch_output::LaunchOutput, management, notify, profile, root_wizard,
    session, session_tui, settings, usage,
};

pub(crate) fn run() -> anyhow::Result<()> {
    // The workflow script sandbox child of `management serve` (JSON lines on
    // stdio; no config, no home, no profile): handled before any setup.
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv == ["workflow", "exec"] {
        return cutex::workflows::exec::run(std::io::stdin().lock(), std::io::stdout().lock());
    }
    // `--version` / `--help` print and exit inside `parse`, before any
    // startup migration below.
    let cli = Cli::parse();
    // Client builds export embedded schemas to --out. Neither spelling
    // needs a local instance, a service manager, or a writable HOME.
    use cutex::cli::args::{HumanCommand, ManagementCommand, ManagementSchemaCommand};
    match cli.command {
        Some(CommandKind::Management { command })
        | Some(CommandKind::Human {
            command: HumanCommand::Management { command },
        }) if matches!(
            &command,
            ManagementCommand::Schema {
                command: ManagementSchemaCommand::Export { .. }
            }
        ) =>
        {
            return management::run_command(command);
        }
        _ => {}
    }
    if let Some(CommandKind::Uninstall { dry_run: _, json, apply, remove_data, expect_plan, resume }) = &cli.command {
        return cutex::upgrade::uninstall::run(*json, *apply, *remove_data, expect_plan.as_deref(), *resume);
    }
    cutex::app_server::pre_turn_notes::install(super::turn_notes::synchronize_in_lane);
    let migrate = instance_preflight(&cli)?;
    let _daemon_instance = acquire_cli_daemon_guard(cli.command.as_ref())?;
    // 2026-10-15: decide once per home whether it predates the auto-mode
    // agent default (before any command writes into the home). Fatal only
    // when a FRESH home's decision cannot be recorded (else a later start
    // would pin it to full access).
    let archive_json = session_archive_requests_json(&cli);
    if migrate {
        // A JSON archive request owns stderr (one JSON object): no notice.
        cutex::config::fresh_agent_permissions::run_on_startup("cli", archive_json)?;
    }
    if archive_json {
        super::app_server_runtime::suppress_background_diagnostics();
    }
    if should_open_session_tui(&cli) {
        return session_tui::run();
    }
    if let Some(CommandKind::Pan { command, json }) = cli.command {
        return super::pan::run(command, json);
    }
    // Offline recovery must work even when the registered directory is missing.
    #[cfg(target_os = "linux")]
    if let Some(CommandKind::Instance {
        command: command @ cutex::cli::args::InstanceCommand::RepairDevice { .. },
    }) = cli.command
    {
        return super::instance_cli::run(command);
    }
    if let Some(CommandKind::Instance {
        command:
            command @ (cutex::cli::args::InstanceCommand::Repair { .. }
            | cutex::cli::args::InstanceCommand::ForgetMissing { .. }),
    }) = cli.command
    {
        return super::instance_cli::run(command);
    }
    root_wizard::set_codez_codex_home(migrate)?;

    match cli.command {
        Some(CommandKind::Pan { command, json }) => super::pan::run(command, json)?,
        Some(CommandKind::List) => profile::list()?,
        Some(CommandKind::Current) => profile::current()?,
        Some(CommandKind::Use { target }) => profile::use_profile(&target)?,
        Some(CommandKind::New { profile }) => launch::new_session(profile.as_deref())?,
        Some(CommandKind::Run {
            profile,
            host,
            agent,
            groups,
            docker_image,
            docker_user_name,
            codex_args,
        }) => {
            let output = LaunchOutput::for_child_args(&codex_args);
            launch::print_build(output);
            let agent_groups = merge_agent_groups(cli.groups, groups);
            launch::run_profile(
                &profile,
                codex_args,
                output,
                cli.host || host,
                cli.agent || agent || !agent_groups.is_empty(),
                agent_groups,
                docker_image,
                docker_user_name,
            )?
        }
        Some(CommandKind::Start { list }) => {
            launch::print_build(LaunchOutput::Human);
            session::start_wizard(&list)?
        }
        Some(CommandKind::Tui) => unreachable!("TUI command is handled before runtime setup"),
        Some(CommandKind::Add {
            from_auth,
            from_config,
            docker_image,
            docker_user_name,
            name,
            cli,
        }) => auth::add(
            &from_auth,
            from_config.as_deref(),
            docker_image,
            docker_user_name,
            &name,
            &cli,
        )?,
        Some(CommandKind::Login {
            name,
            cli,
            api_key,
            base_url,
            provider,
        }) => auth::login(
            name.as_deref(),
            cli.as_deref(),
            api_key.as_deref(),
            base_url.as_deref(),
            provider.as_deref(),
        )?,
        Some(CommandKind::Rename { target, name }) => profile::rename(&target, &name)?,
        Some(CommandKind::Remove { target }) => profile::remove(&target)?,
        Some(CommandKind::Annotate {
            target,
            source,
            clear_source,
            plan,
            clear_plan,
            email,
            clear_email,
        }) => profile::annotate(
            &target,
            source,
            clear_source,
            plan,
            clear_plan,
            email,
            clear_email,
        )?,
        Some(CommandKind::Runtime {
            target,
            host,
            docker_image,
            docker_user_name,
        }) => profile::runtime(&target, host, docker_image, docker_user_name)?,
        Some(CommandKind::Profile { command }) => profile::run_command(command)?,
        Some(CommandKind::Global { command }) => settings::global(command)?,
        Some(CommandKind::Usage {
            period,
            group_by,
            since,
            until,
            last,
            reset_window,
            json,
        }) => usage::run(
            period,
            group_by,
            since.as_deref(),
            until.as_deref(),
            last.as_deref(),
            reset_window,
            json,
        )?,
        Some(CommandKind::Proxy { command }) => settings::proxy(command)?,
        Some(CommandKind::Session { command }) => session::run_command(command)?,
        Some(CommandKind::Quota { profile, config, disable, refresh }) => println!("{}", serde_json::to_string_pretty(&cutex::profiles::quota::command(&profile, config.as_deref(), disable, refresh)?)?),
        Some(CommandKind::Alarm { command }) => {
            use cutex::{agent_bus::alarms,cli::args::AlarmCommand};
            let result=match command {
                AlarmCommand::Set {to,message,at,after,id} => alarms::set("human",alarms::SetArgs {
                    alarm_id:id.unwrap_or_else(||uuid::Uuid::new_v4().to_string()),to:alarms::resolve_local(&to)?,message,at,delay_seconds:after})?,
                AlarmCommand::List => alarms::list(None)?,
                AlarmCommand::Cancel {id} => alarms::cancel(None,&id)?,
                AlarmCommand::RetireLost {apply,before,..} =>
                    alarms::retire::run(alarms::retire::cli_actor()?,!apply,before)?,
            };
            println!("{}",serde_json::to_string_pretty(&result)?);
        },
        Some(CommandKind::Notify { command }) => notify::run_command(command)?,
        Some(CommandKind::Im { command }) => agent::im(command)?,
        Some(CommandKind::Management { command }) => management::run_command(command)?,
        Some(CommandKind::Relay { command }) => management::run_relay(command)?,
        Some(CommandKind::Instance { command }) => super::instance_cli::run(command)?,
        Some(CommandKind::Upgrade { command }) => super::upgrade_cli::run_upgrade(command)?,
        Some(CommandKind::Storage { command }) => super::storage_cli::run(command)?,
        Some(CommandKind::Service { command }) => super::upgrade_cli::run_service(command)?,
        Some(CommandKind::Uninstall { .. }) => unreachable!("uninstall is dispatched before startup"),
        Some(CommandKind::Component { command }) => super::upgrade_cli::run_component(command)?,
        Some(CommandKind::Human { command }) => super::human::run_command(command)?,
        Some(CommandKind::Agent { command }) => agent::run_command(command)?,
        Some(CommandKind::Wizard) => launch::wizard()?,
        None => {
            let output = LaunchOutput::for_child_args(&cli.codex_args);
            launch::print_build(output);
            let agent_groups = normalize_agent_groups(cli.groups);
            launch::quick_run(
                cli.codex_args,
                output,
                cli.quick,
                cli.host,
                cli.agent || !agent_groups.is_empty(),
                agent_groups,
            )?
        }
    }

    Ok(())
}

fn session_archive_requests_json(cli: &Cli) -> bool {
    use cutex::cli::args::{HumanCommand, SessionCommand};
    let command = match cli.command.as_ref() {
        Some(CommandKind::Session { command }) => command,
        Some(CommandKind::Human {
            command: HumanCommand::Session { command },
        }) => command,
        _ => return false,
    };
    match command {
        SessionCommand::Retire { json, .. }
        | SessionCommand::Restore { json, .. }
        | SessionCommand::Delete { json, .. } => *json,
        _ => false,
    }
}

fn should_open_session_tui(cli: &Cli) -> bool {
    match cli.command.as_ref() {
        Some(CommandKind::Tui) => true,
        Some(CommandKind::Start { list }) => session_list_args_are_default(list),
        None => {
            !cli.quick
                && !cli.host
                && !cli.agent
                && normalize_agent_groups(cli.groups.clone()).is_empty()
                && cli.codex_args.is_empty()
        }
        Some(_) => false,
    }
}

fn session_list_args_are_default(list: &SessionListArgs) -> bool {
    let SessionListArgs {
        all,
        offline,
        one_shot,
        host,
        alden,
        attachable,
        projects,
        groups,
        sort,
    } = list;
    !*all
        && !*offline
        && !*one_shot
        && !*host
        && !*alden
        && !*attachable
        && projects.is_empty()
        && groups.is_empty()
        && *sort == SessionListSort::Status
}

#[cfg(test)]
#[path = "../test_support/install_base.rs"]
mod install_base;

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("CLI should parse")
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn repair_device_is_offline_and_requires_both_confirmations() {
        let args = ["tethys-une-core", "instance", "repair-device"];
        assert!(!instance_preflight(&parsed(&args)).unwrap());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--apply", "hash"])).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--confirm-stopped"])).is_err());
        let apply = Cli::try_parse_from(
            args.into_iter().chain(["--apply", "hash", "--confirm-stopped"]),
        ).unwrap();
        assert!(!instance_preflight(&apply).unwrap());
    }

    #[test]
    fn forget_missing_skips_normal_startup_and_requires_both_confirmations() {
        let args = ["cutex", "instance", "forget-missing", "--data-dir", "/data"];
        assert!(!instance_preflight(&parsed(&args)).unwrap());
        assert!(Cli::try_parse_from(&args[..3]).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--apply", "hash"])).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--confirm-stopped"])).is_err());
        let apply =
            Cli::try_parse_from(
                args.into_iter()
                    .chain(["--apply", "hash", "--confirm-stopped"]),
            )
            .unwrap();
        assert!(!instance_preflight(&apply).unwrap());
    }

    #[test]
    fn instance_repair_skips_normal_startup_and_requires_both_confirmations() {
        let args = [
            "cutex",
            "instance",
            "repair",
            "--data-dir",
            "/data",
            "--instance-id",
            "ci-test-123",
        ];
        assert!(!instance_preflight(&parsed(&args)).unwrap());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--apply", "hash"])).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--confirm-stopped"])).is_err());
        let apply =
            Cli::try_parse_from(
                args.into_iter()
                    .chain(["--apply", "hash", "--confirm-stopped"]),
            )
            .unwrap();
        assert!(!instance_preflight(&apply).unwrap());
    }

    #[test]
    fn default_home_preflight_keeps_an_existing_legacy_instance_in_place() {
        let home = super::super::test_home::IsolatedTestHome::new("legacy-cli").unwrap();
        let data = home.root().join(".cutex");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("instance-id"), b"ci-legacy-123456\n").unwrap();
        for program in ["cutex", "tethys-une-core"] {
            assert!(instance_preflight(&parsed(&[program, "list"])).unwrap());
            assert_eq!(cutex::config::paths::config_dir().unwrap(), data);
            assert_eq!(
                std::fs::read(data.join("instance-id")).unwrap(),
                b"ci-legacy-123456\n"
            );
            assert!(!home.root().join(".tethys-une").exists());
        }
    }

    #[test]
    fn default_home_preflight_initializes_one_fresh_instance_for_both_commands() {
        if install_base::ran_without_override(
            "cli_app::app::tests::default_home_preflight_initializes_one_fresh_instance_for_both_commands",
        ) {
            return;
        }
        let home = super::super::test_home::IsolatedTestHome::new("fresh-cli").unwrap();
        let data = home.root().join(".tethys-une");
        assert!(!data.exists());
        assert!(instance_preflight(&parsed(&["cutex", "list"])).unwrap());
        let id = cutex::config::identity::read_instance_id(&data)
            .unwrap()
            .unwrap();
        assert!(instance_preflight(&parsed(&["tethys-une-core", "list"])).unwrap());
        assert_eq!(
            cutex::config::identity::read_instance_id(&data).unwrap(),
            Some(id.clone())
        );
        let old = home.root().join(".cutex");
        assert!(cutex::config::identity::same_root(&old, &data).unwrap());
        assert_eq!(
            cutex::config::identity::read_instance_id(&old)
                .unwrap()
                .unwrap(),
            id
        );
    }

    #[test]
    fn default_home_preflight_rejects_two_populated_roots_before_any_migration() {
        let home = super::super::test_home::IsolatedTestHome::new("dual-cli").unwrap();
        let roots = [(".cutex", "ci-legacy-123456"), (".tethys-une", "ci-current-789123")];
        for (name, id) in roots {
            let data = home.root().join(name);
            std::fs::create_dir(&data).unwrap();
            std::fs::write(data.join("instance-id"), id).unwrap();
        }
        for program in ["cutex", "tethys-une-core"] {
            let error = instance_preflight(&parsed(&[program, "list"])).unwrap_err();
            assert!(error.to_string().contains("ambiguous default instance directories"), "{error:#}");
        }
        for (name, id) in roots {
            let data = home.root().join(name);
            assert_eq!(std::fs::read_to_string(data.join("instance-id")).unwrap(), id);
            assert_eq!(std::fs::read_dir(data).unwrap().count(), 1);
        }
        assert!(!home.root().join(".tethys-une-registry").exists());
    }

    #[test]
    fn offline_cli_takes_instance_lock_and_online_cli_does_not() {
        let _home = super::super::test_home::IsolatedTestHome::new("offline-daemon-instance").unwrap();
        let offline = parsed(&["cutex", "storage", "rollback-export", "--target", "r256", "--daemon-stopped"]);
        let held = acquire_cli_daemon_guard(offline.command.as_ref()).unwrap().unwrap();
        let error = acquire_cli_daemon_guard(offline.command.as_ref()).unwrap_err();
        assert!(error.to_string().contains("management_daemon_already_running"));
        for args in [
            &["cutex", "list"][..],
            &["cutex", "storage", "usage-index"],
            &["cutex", "storage", "rollback-export", "--target", "r256"],
        ] {
            assert!(acquire_cli_daemon_guard(parsed(args).command.as_ref()).unwrap().is_none());
        }
        drop(held);
        assert!(acquire_cli_daemon_guard(offline.command.as_ref()).unwrap().is_some());
    }

    #[test]
    fn read_only_probes_and_the_upgrade_runner_skip_startup_migrations() {
        for probe in [
            &["cutex", "upgrade", "selftest", "--json"][..],
            &["cutex", "instance", "show", "--json"],
            &["cutex", "service", "install", "--dry-run"],
            &["cutex", "service", "uninstall", "--dry-run"],
            &["cutex", "upgrade", "run", "upg-0123456789ab"],
            &["cutex", "upgrade", "apply"],
            &["cutex", "upgrade", "status", "--json"],
            &["cutex", "upgrade", "history"],
            &["cutex", "service", "status"],
            &["cutex", "component", "index", "status"],
            &["cutex", "component", "index", "verify-kit", "kit"],
            &["cutex", "im", "show", "demo"],
            &["cutex", "storage", "rollback-export", "--target", "r256", "--daemon-stopped"],
        ] {
            assert!(skips_startup_migrations(&parsed(probe)), "{probe:?}");
        }
        for command in [
            &["cutex", "management", "serve"][..],
            &["cutex", "list"],
            &["cutex"],
        ] {
            assert!(!skips_startup_migrations(&parsed(command)), "{command:?}");
        }
        // `--version` never reaches them: clap prints and returns first.
        let version = Cli::try_parse_from(["cutex", "--version"]).unwrap_err();
        assert_eq!(version.kind(), clap::error::ErrorKind::DisplayVersion);
    }

    #[test]
    fn ordinary_writers_require_admission_before_the_first_migration() {
        for command in [
            &["cutex"][..],
            &["cutex", "list"],
            &["cutex", "management", "serve"],
            &["cutex", "human", "management", "serve"],
            &["cutex", "agent", "serve"],
            &["cutex", "session", "list"],
            &["cutex", "human", "session", "list"],
            &["cutex", "proxy", "show", "demo"],
            &["cutex", "management", "users", "list"],
            &["cutex", "human", "management", "users", "list"],
            &[
                "cutex",
                "management",
                "client-token",
                "issue",
                "--label",
                "demo",
            ],
            &[
                "cutex",
                "human",
                "management",
                "client-token",
                "revoke",
                "demo",
            ],
            &[
                "cutex",
                "human",
                "status-animation",
                "demo.json",
                "--install",
            ],
            &["cutex", "component", "index", "import-kit", "kit"],
            &["cutex", "agent", "status"],
            &["cutex", "service", "run"],
        ] {
            assert!(!skips_startup_migrations(&parsed(command)), "{command:?}");
        }
        for command in [
            &["cutex", "service", "install"][..],
            &["cutex", "instance", "show"],
            &["cutex", "instance", "init", "--name", "demo", "--management-port", "3001", "--agent-bus-port", "3002"],
            &["cutex", "upgrade", "status"],
            &["cutex", "service", "status"],
            &["cutex", "upgrade", "run", "upg-0123456789ab"],
        ] {
            assert!(skips_startup_migrations(&parsed(command)), "{command:?}");
        }
    }

    fn assert_non_default(update: impl FnOnce(&mut SessionListArgs)) {
        let mut list = SessionListArgs::default();
        update(&mut list);
        assert!(!session_list_args_are_default(&list));
    }

    #[test]
    fn default_root_tui_and_bare_start_open_the_session_tui() {
        assert!(should_open_session_tui(&parsed(&["cutex"])));
        assert!(should_open_session_tui(&parsed(&["cutex", "tui"])));
        assert!(should_open_session_tui(&parsed(&["cutex", "start"])));
        assert!(should_open_session_tui(&parsed(&[
            "cutex", "start", "--sort", "status",
        ])));
    }

    #[test]
    fn every_non_default_start_list_field_keeps_the_compatibility_picker() {
        assert!(session_list_args_are_default(&SessionListArgs::default()));
        assert_non_default(|list| list.all = true);
        assert_non_default(|list| list.offline = true);
        assert_non_default(|list| list.one_shot = true);
        assert_non_default(|list| list.host = true);
        assert_non_default(|list| list.alden = true);
        assert_non_default(|list| list.attachable = true);
        assert_non_default(|list| list.projects.push("waveline".to_string()));
        assert_non_default(|list| list.groups.push("waveline".to_string()));
        assert_non_default(|list| list.sort = SessionListSort::Recent);
    }

    #[test]
    fn plain_launch_intent_never_opens_the_tui() {
        for invocation in [
            &["cutex", "--quick"][..],
            &["cutex", "--host"][..],
            &["cutex", "--agent"][..],
            &["cutex", "--group", "waveline"][..],
            &["cutex", "--", "--version"][..],
        ] {
            assert!(!should_open_session_tui(&parsed(invocation)));
        }
    }

    #[test]
    fn json_archive_commands_suppress_unrelated_background_diagnostics() {
        assert!(session_archive_requests_json(&parsed(&[
            "cutex",
            "session",
            "retire",
            "session-1",
            "--json"
        ])));
        assert!(session_archive_requests_json(&parsed(&[
            "cutex",
            "session",
            "restore",
            "session-1",
            "--json"
        ])));
        assert!(!session_archive_requests_json(&parsed(&[
            "cutex",
            "session",
            "retire",
            "session-1"
        ])));
    }

    #[test]
    fn filtered_start_and_explicit_wizards_remain_fallback_routes() {
        assert!(!should_open_session_tui(&parsed(&[
            "cutex",
            "start",
            "--attachable",
        ])));
        assert!(!should_open_session_tui(&parsed(&[
            "cutex", "start", "--sort", "recent",
        ])));
        assert!(!should_open_session_tui(&parsed(&["cutex", "wizard",])));
        assert!(!should_open_session_tui(&parsed(&["cutex", "config",])));
        assert!(!should_open_session_tui(&parsed(&[
            "cutex", "session", "wizard",
        ])));
    }
}

/// Only explicitly local reads, after instance and configuration validation.
/// A profile lookup can migrate accounts, a user snapshot can initialize its
/// store, and component inventory may probe a running service.
fn read_only_query(command: &CommandKind) -> bool {
    use cutex::cli::args::{
        AgentCommand, AlarmCommand, ComponentCommand, ComponentIndexCommand, GlobalCommand,
        HostsCommand, HumanCommand, ImCommand, ManagementClientTokenCommand, ManagementCommand,
        ProxyCommand,
    };
    match command {
        CommandKind::Management { command }
        | CommandKind::Human {
            command: HumanCommand::Management { command },
        } => matches!(
            command,
            ManagementCommand::ClientToken {
                command: ManagementClientTokenCommand::List
            }
        ),
        CommandKind::Global {
            command: GlobalCommand::Show,
        }
        | CommandKind::Proxy {
            command: ProxyCommand::Show { profile: None },
        }
        | CommandKind::Alarm {
            command: AlarmCommand::List,
        }
        | CommandKind::Agent {
            command: AgentCommand::Log { .. },
        }
        | CommandKind::Im {
            command: ImCommand::List | ImCommand::Show { .. },
        }
        | CommandKind::Human {
            command:
                HumanCommand::Hosts {
                    command: HostsCommand::List,
                }
                | HumanCommand::StatusAnimation { install: false, .. },
        }
        | CommandKind::Component {
            command:
                ComponentCommand::Index {
                    command: ComponentIndexCommand::Status | ComponentIndexCommand::VerifyKit { .. },
                },
        } => true,
        _ => false,
    }
}

/// Dedicated installers and upgrade runners own their discovery and
/// transaction. The admitted daemon decides permissions after handoff.
/// Probes must leave even an empty home unchanged. Instance init moves
/// the decision after it has selected and secured the independent home.
pub(crate) fn skips_startup_migrations(cli: &Cli) -> bool {
    #[cfg(target_os = "linux")]
    if is_device_repair(cli) {
        return true;
    }
    use cutex::cli::args::{InstanceCommand, ServiceCommand, StorageCommand};
    matches!(
        &cli.command,
        Some(CommandKind::Pan { .. } | CommandKind::Upgrade { .. } | CommandKind::Uninstall { .. })
            | Some(CommandKind::Instance {
                command: InstanceCommand::Init { .. }
                    | InstanceCommand::Show { .. }
                    | InstanceCommand::Repair { .. }
                    | InstanceCommand::ForgetMissing { .. }
            })
            | Some(CommandKind::Service {
                command: ServiceCommand::Status
                    | ServiceCommand::Install { .. }
                    | ServiceCommand::Uninstall { .. }
            })
            | Some(CommandKind::Storage {
                command: StorageCommand::RollbackExport { .. }
                    | StorageCommand::ArtifactNoticeRollback { .. }
                    | StorageCommand::RosterStatus
                    | StorageCommand::RosterImport { .. }
                    | StorageCommand::OwnerInputImport { .. }
                    | StorageCommand::RewriteTemplatesImport { .. }
                    | StorageCommand::RosterExport { .. }
                    | StorageCommand::NotificationStore { .. }
                    | StorageCommand::ApprovalStore { .. }
                    | StorageCommand::SessionRowsImport { .. }
            })
    ) || cli.command.as_ref().is_some_and(read_only_query)
}

#[cfg(target_os = "linux")]
fn is_device_repair(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Some(CommandKind::Instance {
            command: cutex::cli::args::InstanceCommand::RepairDevice { .. }
        })
    )
}

/// Return whether this invocation should run the data migrations. Only
/// ordinary writers may establish a new default home here, before even
/// the daemon lock creates runtime/. Dedicated operations own discovery.
fn instance_preflight(cli: &Cli) -> anyhow::Result<bool> {
    #[cfg(target_os = "linux")]
    if is_device_repair(cli) {
        return Ok(false);
    }
    use cutex::cli::args::{AgentCommand, HumanCommand, InstanceCommand, ManagementCommand, ServiceCommand};
    let exempt = matches!(
        &cli.command,
        Some(CommandKind::Instance {
            command: InstanceCommand::Init { .. }
                | InstanceCommand::Show { .. }
                | InstanceCommand::Repair { .. }
                | InstanceCommand::ForgetMissing { .. }
        })
    );
    if !exempt {
        cutex::config::instance::preflight()?;
    }
    let server = matches!(
        &cli.command,
        Some(CommandKind::Management { command: ManagementCommand::Serve { .. } })
            | Some(CommandKind::Human { command: HumanCommand::Management { command: ManagementCommand::Serve { .. } } })
            | Some(CommandKind::Agent { command: AgentCommand::Serve { .. } })
    );
    if server {
        cutex::config::instance::scrub_inherited_agent_env();
    }
    if skips_startup_migrations(cli) {
        return Ok(false);
    }
    if matches!(&cli.command, Some(CommandKind::Service { command: ServiceCommand::Run })) {
        // The supervisor opens runtime/services before either daemon starts.
        // It must never bootstrap an empty home or rely only on an ID.
        anyhow::ensure!(
            cfg!(windows),
            "service run requires the Windows supervisor. Use the system service manager (systemd or launchd) on this platform"
        );
        let layout = cutex::upgrade::layout::Layout::detect_checked()?
            .ok_or_else(|| anyhow::anyhow!("supervisor requires an existing managed instance"))?;
        cutex::upgrade::identity::ensure_supervisor_identity(&layout)?;
    } else if cutex::config::instance::custom_home()?.is_none() {
        // Even list can migrate an old account store. Decide permissions
        // before those writes can become evidence of an existing home.
        cutex::upgrade::identity::ensure_daemon_identity()?;
    }
    Ok(true)
}

fn acquire_cli_daemon_guard(command: Option<&CommandKind>) -> anyhow::Result<Option<std::fs::File>> {
    use cutex::cli::args::{HumanCommand, ManagementCommand, StorageCommand};
    match command {
        Some(CommandKind::Management { command: ManagementCommand::Serve { port, bind, .. } })
        | Some(CommandKind::Human { command: HumanCommand::Management {
            command: ManagementCommand::Serve { port, bind, .. },
        } }) =>
            management::acquire_daemon_instance(*port, bind).map(Some),
        Some(CommandKind::Storage { command }) => {
            let stopped = match command {
                StorageCommand::SessionRowsImport { daemon_stopped, .. }
                | StorageCommand::NotificationStore { daemon_stopped, .. }
                | StorageCommand::ApprovalStore { daemon_stopped, .. }
                | StorageCommand::AsksArchive { daemon_stopped, .. }
                | StorageCommand::AsksArchiveRestore { daemon_stopped, .. }
                | StorageCommand::RosterImport { daemon_stopped }
                | StorageCommand::OwnerInputImport { daemon_stopped }
                | StorageCommand::RewriteTemplatesImport { daemon_stopped }
                | StorageCommand::RosterExport { daemon_stopped }
                | StorageCommand::ArtifactNoticeRollback { daemon_stopped }
                | StorageCommand::RollbackExport { daemon_stopped, .. } => *daemon_stopped,
                StorageCommand::UsageIndex { .. } | StorageCommand::RosterStatus => false,
            };
            stopped.then(management::acquire_instance_lock).transpose()
        }
        _ => Ok(None),
    }
}
