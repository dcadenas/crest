//! Agent flags must reach the backend unchanged, even if they look like Crest options.
use crest::cli::{CliAction, parse_args};
use serde_json::json;

#[test]
fn start_preserves_backend_flags_after_separator_or_arg() {
    for flags in [
        vec!["--", "--session", "ses_worker", "--json", "--help"],
        vec![
            "--arg",
            "--session",
            "--arg",
            "ses_worker",
            "--arg",
            "--json",
            "--arg",
            "--help",
        ],
    ] {
        let args = [
            "crest",
            "--session",
            "ses_caller",
            "start",
            "--backend",
            "opencode",
        ]
        .into_iter()
        .chain(flags)
        .map(str::to_owned);
        let CliAction::Rpc {
            request,
            json_output,
            ..
        } = parse_args(args).unwrap()
        else {
            panic!("expected a start RPC");
        };
        assert_eq!(
            request.caller.native_session_id.as_deref(),
            Some("ses_caller")
        );
        assert!(!json_output);
        assert_eq!(
            request.params["args"],
            json!(["--session", "ses_worker", "--json", "--help"])
        );
    }
}

#[test]
fn handoff_preserves_flags_including_replace() {
    let args = [
        "crest",
        "--json",
        "handoff",
        "--replace",
        "owner",
        "--arg",
        "--replace",
        "--",
        "--session",
        "ses_worker",
    ];
    let CliAction::Handoff {
        replace_target,
        start_params,
        json_output,
        ..
    } = parse_args(args.into_iter().map(str::to_owned)).unwrap()
    else {
        panic!("expected a handoff RPC");
    };
    assert!(json_output);
    assert_eq!(replace_target, "owner");
    assert_eq!(
        start_params["args"],
        json!(["--replace", "--session", "ses_worker"])
    );
}

#[test]
fn pinned_client_preserves_backend_identity_and_literal_arguments() {
    let path = "/home/a b/model:clients/codex";
    let args = [
        "crest",
        "start",
        "--backend",
        "codex",
        "--executable",
        path,
        "--",
        "--executable",
        "literal",
        "--model",
        "example-model",
    ];
    let CliAction::Rpc { request, .. } = parse_args(args.into_iter().map(str::to_owned)).unwrap()
    else {
        panic!("expected a start RPC");
    };
    assert_eq!(
        request.params["backend"],
        json!({"kind": "codex", "executable": path})
    );
    assert_eq!(
        request.params["args"],
        json!(["--executable", "literal", "--model", "example-model"])
    );
}
