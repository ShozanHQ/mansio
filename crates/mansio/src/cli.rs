//! The command line, built from the operations: `mansio work pull`,
//! `mansio webhooks list` and the rest, each flag a parameter.

use clap::{Arg, ArgAction, ArgMatches, Command, value_parser};
use secrecy::SecretString;
use serde_json::{Map, Value};

use crate::client::Connection;
use crate::ops::{Kind, Op};

/// The command that serves the operations as MCP tools on stdio.
pub const MCP: &str = "mcp";

/// What the command line asks for.
#[derive(Debug)]
pub enum Chosen {
    /// An operation and its arguments.
    Op(Op, Map<String, Value>),
    /// The MCP server.
    Mcp,
}

/// The groups of commands, in the order they are listed.
const GROUPS: [(&str, &str); 6] = [
    (
        "work",
        "Work items: publish, claim, extend, complete and fail them.",
    ),
    ("alerts", "Alerts: publish and acknowledge them."),
    (
        "principals",
        "Credentials: issue, list and withdraw them. Admin only.",
    ),
    (
        "registry",
        "The registry: every issuer and its principals, and blocking them. Admin only.",
    ),
    (
        "webhooks",
        "Webhooks: deliver a topic, signed, to a URL. Admin only.",
    ),
    (
        "consumers",
        "Named consumers: where each one stands on a topic.",
    ),
];

fn parse_json(text: &str) -> Result<Value, String> {
    serde_json::from_str(text).map_err(|e| format!("not valid JSON: {e}"))
}

/// JSON kept as the text it was written as (see [`Kind::Json`]).
fn parse_json_text(text: &str) -> Result<Value, String> {
    serde_json::value::RawValue::from_string(mansio_core::compact_json(text.trim()))
        .map(|raw| Value::String(raw.get().to_owned()))
        .map_err(|e| format!("not valid JSON: {e}"))
}

fn leaf(op: Op, name: &'static str) -> Command {
    let mut command = Command::new(name).about(op.about());
    for param in op.params() {
        let mut arg = Arg::new(param.name)
            .value_name(param.name.to_uppercase())
            .help(param.help)
            .required(param.required);
        arg = match param.kind {
            Kind::Text => arg.long(param.flag()),
            Kind::Int => arg.long(param.flag()).value_parser(value_parser!(u64)),
            Kind::Bool => arg.long(param.flag()).action(ArgAction::SetTrue),
            Kind::Json => arg.long(param.flag()).value_parser(parse_json_text),
            Kind::Scopes => arg.long(param.flag()).value_parser(parse_json),
            // Every word after `--`, flags included, is the command's.
            Kind::Argv => arg.num_args(1..).last(true),
        };
        command = command.arg(arg);
    }
    command
}

/// The whole command line.
pub fn command() -> Command {
    let mut root = Command::new("mansio")
        .version(env!("CARGO_PKG_VERSION"))
        .about("Publish to, read from and work the mansio bus")
        .long_about(
            "Publish to, read from and work the mansio bus.\n\n\
             Every command talks to the server at MANSIO_URL (or --url) with the bearer \
             token in MANSIO_TOKEN (or --token), and prints JSON, one object per line.",
        )
        .subcommand_required(true)
        .arg_required_else_help(true)
        .arg(
            Arg::new("url")
                .long("url")
                .global(true)
                .value_name("URL")
                .help("The server. Default: $MANSIO_URL, else http://127.0.0.1:7070."),
        )
        .arg(
            Arg::new("token")
                .long("token")
                .global(true)
                .value_name("TOKEN")
                .help("The bearer token. Default: $MANSIO_TOKEN. Without one nothing is sent."),
        );
    let mut groups: Vec<Command> = GROUPS
        .iter()
        .map(|(name, about)| {
            Command::new(*name)
                .about(*about)
                .subcommand_required(true)
                .arg_required_else_help(true)
        })
        .collect();
    for op in Op::ALL {
        match *op.path() {
            [name] => root = root.subcommand(leaf(op, name)),
            [group, name] => {
                if let Some(at) = GROUPS.iter().position(|(known, _)| *known == group) {
                    let taken = std::mem::replace(&mut groups[at], Command::new(group));
                    groups[at] = taken.subcommand(leaf(op, name));
                }
            }
            _ => {}
        }
    }
    for group in groups {
        root = root.subcommand(group);
    }
    root.subcommand(Command::new(MCP).about(
        "Serve the operations as MCP tools on stdin and stdout, for an agent's harness to run.",
    ))
}

/// The connection flags.
pub fn connection(matches: &ArgMatches) -> Connection {
    Connection {
        url: matches.get_one::<String>("url").cloned(),
        token: matches
            .get_one::<String>("token")
            .cloned()
            .map(SecretString::from),
    }
}

/// Which operation was asked for, and with what.
///
/// # Errors
///
/// Fails if the command line names a command this build does not know, which
/// the parser has already refused.
pub fn chosen(matches: &ArgMatches) -> anyhow::Result<Chosen> {
    let mut path: Vec<&str> = Vec::new();
    let mut current = matches;
    while let Some((name, inner)) = current.subcommand() {
        path.push(name);
        current = inner;
    }
    if path == [MCP] {
        return Ok(Chosen::Mcp);
    }
    let op = Op::from_path(&path)
        .ok_or_else(|| anyhow::anyhow!("{} is not a command", path.join(" ")))?;
    let mut args = Map::new();
    for param in op.params() {
        let value = match param.kind {
            Kind::Text => current
                .get_one::<String>(param.name)
                .map(|text| Value::String(text.clone())),
            Kind::Int => current.get_one::<u64>(param.name).map(|n| Value::from(*n)),
            Kind::Bool => current.get_flag(param.name).then_some(Value::Bool(true)),
            Kind::Json | Kind::Scopes => current.get_one::<Value>(param.name).cloned(),
            Kind::Argv => current
                .get_many::<String>(param.name)
                .map(|words| Value::Array(words.map(|word| Value::String(word.clone())).collect())),
        };
        if let Some(value) = value {
            args.insert(param.name.to_owned(), value);
        }
    }
    Ok(Chosen::Op(op, args))
}

#[cfg(test)]
mod tests {
    use secrecy::ExposeSecret;
    use serde_json::json;

    use super::*;

    fn parse(args: &[&str]) -> Result<ArgMatches, clap::Error> {
        command().try_get_matches_from(std::iter::once("mansio").chain(args.iter().copied()))
    }

    #[test]
    fn the_command_line_is_consistent() {
        command().debug_assert();
    }

    #[test]
    fn publish_collects_what_was_given() {
        let matches = parse(&[
            "publish",
            "--tenant",
            "acme",
            "--topic",
            "facts.build",
            "--type",
            "build.done",
            "--source",
            "ci",
            "--data",
            r#"{"ok":true}"#,
            "--correlation-id",
            "c1",
        ])
        .unwrap();
        let Chosen::Op(op, args) = chosen(&matches).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(op, Op::Publish);
        assert_eq!(
            Value::Object(args),
            json!({
                "tenant": "acme",
                "topic": "facts.build",
                "type": "build.done",
                "source": "ci",
                "data": r#"{"ok":true}"#,
                "correlation_id": "c1",
            })
        );
    }

    #[test]
    fn nested_commands_and_numbers_are_found() {
        let matches = parse(&[
            "work",
            "pull",
            "--tenant",
            "acme",
            "--queue",
            "builds",
            "--consumer",
            "w1",
            "--wait",
            "5",
        ])
        .unwrap();
        let Chosen::Op(op, args) = chosen(&matches).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(op, Op::WorkPull);
        assert_eq!(args["wait"], json!(5));
        assert_eq!(args["consumer"], json!("w1"));
    }

    #[test]
    fn poll_offsets_is_a_flag_that_takes_no_value() {
        let poll = ["poll", "--tenant", "acme", "--topic", "facts.build"];
        let mut with = poll.to_vec();
        with.push("--offsets");
        let Chosen::Op(op, args) = chosen(&parse(&with).unwrap()).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(op, Op::Poll);
        assert_eq!(args["offsets"], json!(true));
        let Chosen::Op(op, args) = chosen(&parse(&poll).unwrap()).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(op, Op::Poll);
        assert!(!args.contains_key("offsets"));
    }

    #[test]
    fn the_connection_flags_work_before_and_after_the_command() {
        for args in [
            &[
                "--url",
                "http://h:1",
                "--token",
                "t",
                "poll",
                "--tenant",
                "a",
                "--topic",
                "alerts",
            ][..],
            &[
                "poll",
                "--tenant",
                "a",
                "--topic",
                "alerts",
                "--url",
                "http://h:1",
                "--token",
                "t",
            ][..],
        ] {
            let matches = parse(args).unwrap();
            let connection = connection(&matches);
            assert_eq!(connection.url.as_deref(), Some("http://h:1"));
            assert_eq!(
                connection.token.as_ref().map(ExposeSecret::expose_secret),
                Some("t")
            );
        }
    }

    fn watch_args(rest: &[&str]) -> Map<String, Value> {
        let mut args = vec!["watch", "--tenant", "acme", "--topic", "facts.build"];
        args.extend(rest);
        let Chosen::Op(op, args) = chosen(&parse(&args).unwrap()).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(op, Op::Watch);
        args
    }

    #[test]
    fn watch_takes_the_words_after_the_double_dash_as_its_command() {
        let args = watch_args(&["--consumer", "c", "--", "a", "b", "c"]);
        assert_eq!(
            Value::Object(args),
            json!({
                "tenant": "acme",
                "topic": "facts.build",
                "consumer": "c",
                "command": ["a", "b", "c"],
            })
        );
        // Words that look like flags are the command's, the token's included.
        let matches = parse(&[
            "watch",
            "--tenant",
            "acme",
            "--topic",
            "facts.build",
            "--",
            "sh",
            "-c",
            "x",
            "--token",
            "t",
            "--limit",
            "1",
        ])
        .unwrap();
        assert!(connection(&matches).token.is_none());
        let Chosen::Op(_, args) = chosen(&matches).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(
            args["command"],
            json!(["sh", "-c", "x", "--token", "t", "--limit", "1"])
        );
        assert!(!args.contains_key("limit"));
    }

    #[test]
    fn watch_without_a_command_parses_as_it_did() {
        assert_eq!(
            Value::Object(watch_args(&["--from", "3", "--limit", "2"])),
            json!({"tenant": "acme", "topic": "facts.build", "from": 3, "limit": 2})
        );
        // A `--` with nothing after it is no command.
        assert_eq!(
            Value::Object(watch_args(&["--"])),
            json!({"tenant": "acme", "topic": "facts.build"})
        );
    }

    #[test]
    fn watch_takes_wait_and_until_caught_up_as_flags() {
        assert_eq!(
            Value::Object(watch_args(&["--wait", "30", "--until-caught-up"])),
            json!({
                "tenant": "acme",
                "topic": "facts.build",
                "wait": 30,
                "until_caught_up": true,
            })
        );
        assert!(!watch_args(&["--wait", "30"]).contains_key("until_caught_up"));
        assert!(
            parse(&[
                "watch",
                "--tenant",
                "acme",
                "--topic",
                "facts.build",
                "--until-caught-up",
                "yes",
            ])
            .is_err()
        );
    }

    #[test]
    fn work_run_takes_the_words_after_the_double_dash_and_needs_them() {
        let claim = [
            "work",
            "run",
            "--tenant",
            "acme",
            "--queue",
            "builds",
            "--consumer",
            "w1",
            "--wait",
            "5",
        ];
        let mut with = claim.to_vec();
        with.extend(["--", "a", "b"]);
        let Chosen::Op(op, args) = chosen(&parse(&with).unwrap()).unwrap() else {
            panic!("not an operation");
        };
        assert_eq!(op, Op::WorkRun);
        assert_eq!(
            Value::Object(args),
            json!({
                "tenant": "acme",
                "queue": "builds",
                "consumer": "w1",
                "wait": 5,
                "command": ["a", "b"],
            })
        );

        let mut empty = claim.to_vec();
        empty.push("--");
        for args in [&claim[..], &empty[..]] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn mcp_is_a_command() {
        assert!(matches!(
            chosen(&parse(&["mcp"]).unwrap()).unwrap(),
            Chosen::Mcp
        ));
    }

    #[test]
    fn bad_arguments_are_refused_by_the_parser() {
        for args in [
            &[
                "publish", "--tenant", "acme", "--topic", "alerts", "--source", "s",
            ][..],
            &["poll", "--tenant", "acme"][..],
            &[
                "poll", "--tenant", "acme", "--topic", "alerts", "--offset", "-1",
            ][..],
            &[
                "poll",
                "--tenant",
                "acme",
                "--topic",
                "alerts",
                "--offsets",
                "true",
            ][..],
            &[
                "publish", "--tenant", "acme", "--topic", "alerts", "--type", "t", "--source", "s",
                "--data", "{",
            ][..],
            &[
                "work",
                "publish",
                "--tenant",
                "acme",
                "--queue",
                "builds",
                "--type",
                "t",
                "--source",
                "s",
                "--idempotency-key",
                "k1",
            ][..],
            &["work"][..],
            &["work", "nope"][..],
            &["nope"][..],
            &[][..],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn help_is_not_an_error_and_names_every_command() {
        let error = parse(&["--help"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::DisplayHelp);
        let help = error.to_string();
        for word in [
            "publish",
            "poll",
            "watch",
            "work",
            "alerts",
            "principals",
            "registry",
            "webhooks",
            "consumers",
            "mcp",
        ] {
            assert!(help.contains(word), "{word} is not in the help");
        }
    }
}
